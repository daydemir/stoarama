package main

// Generation 3 is deliberately not another ordinary nightly planner. It is
// the bounded append-only replacement of the exact 38 repair-affected hours.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/recordingnaming"
	"github.com/jackc/pgx/v5/pgxpool"
)

const gen3RosterSHA = "95b599bf2696e6298dfb5d61738de74463224348d17d841fabed807352552336"
const gen3OldBatch = "recovery-keep20pad-20261202"

type gen3Target struct {
	HourID, Status string
	Excluded       int
}
type gen3GSS struct {
	LoadID                      int64 `json:"load_id"`
	Generations, Live, Rollback string
	Proof                       gen3RegistryProof
}
type gen3Bundle struct {
	Work     collation.HourWork
	Manifest collation.HourManifest
	Body     []byte
	SHA      string
	Endpoint string
	GSS      gen3GSS
}

func gen3Digest(body []byte) string { sum := sha256.Sum256(body); return hex.EncodeToString(sum[:]) }

func readGen3Roster(path string) ([]gen3Target, error) {
	body, err := os.ReadFile(path)
	if err != nil || gen3Digest(body) != gen3RosterSHA {
		return nil, errors.New("exact reviewed 38-hour predecessor roster required")
	}
	lines := strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
	if len(lines) != 39 || lines[0] != "hour_id\tstatus\tpreviously_repaired_excluded\tother_excluded" {
		return nil, errors.New("gen3 roster shape differs")
	}
	out := make([]gen3Target, 0, 38)
	for _, line := range lines[1:] {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 || fields[3] != "0" {
			return nil, errors.New("gen3 roster row invalid")
		}
		n, err := strconv.Atoi(fields[2])
		if err != nil || n <= 0 {
			return nil, errors.New("gen3 roster exclusion invalid")
		}
		out = append(out, gen3Target{fields[0], fields[1], n})
	}
	return out, nil
}

// selectGen3Target chooses one exact member of the already SHA-pinned
// predecessor roster. Planning a singleton uses the same checks as approval
// without spending a live read-only window re-querying all 38 hours.
func selectGen3Target(roster []gen3Target, hourID string) ([]gen3Target, error) {
	var selected []gen3Target
	for _, target := range roster {
		if target.HourID == hourID {
			selected = append(selected, target)
		}
	}
	if len(selected) != 1 {
		return nil, errors.New("predecessor not in reviewed roster exactly once")
	}
	return selected, nil
}

func gen3GSSState(ctx context.Context, pool *pgxpool.Pool) (gen3GSS, error) {
	var g gen3GSS
	err := pool.QueryRow(ctx, `SELECT c.p_id,c.p_generations,c.p_live,c.p_rollback FROM delivery_nas_source_hold_release_current() c
 JOIN gss_public_generation_pin p ON p.singleton AND p.generation=c.p_live`).Scan(&g.LoadID, &g.Generations, &g.Live, &g.Rollback)
	if err != nil || g.LoadID <= 0 || g.Live == "" || g.Rollback == "" {
		return g, errors.New("live and rollback GSS roster not proven")
	}
	return g, nil
}
func gen3PredecessorUnserved(ctx context.Context, pool *pgxpool.Pool, id int64) error {
	var blocked bool
	err := pool.QueryRow(ctx, `SELECT
 EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN delivery_keep_holds k
 ON k.object_key=o.object_key OR (k.sha256=o.sha256 AND k.size_bytes=o.size_bytes) WHERE o.collation_hour_id=$1)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN delivery_keep_output_dependencies d ON d.output_id=o.id WHERE o.collation_hour_id=$1)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN nas_cleanup_gss_source_outputs s ON s.object_key=o.object_key
 CROSS JOIN delivery_nas_source_hold_release_current() c WHERE o.collation_hour_id=$1 AND s.generation IN(c.p_live,c.p_rollback))
 OR EXISTS(SELECT 1 FROM recording_collation_hours h LEFT JOIN recording_collation_outputs o ON o.collation_hour_id=h.id
 WHERE h.id=$1 AND (collation_v2_recovery_retirement_pending(h.manifest_object_key) OR collation_v2_recovery_retirement_pending(o.object_key)))`, id).Scan(&blocked)
	if err != nil {
		return fmt.Errorf("gen3 predecessor dependency check unavailable: %w", err)
	}
	if blocked {
		return errors.New("gen3 predecessor is held for served content or pending retirement")
	}
	return nil
}

func planGen3(ctx context.Context, pool *pgxpool.Pool, roster []gen3Target, ledgerPath string) ([]collation.HourWork, error) {
	ledgerBytes, err := os.ReadFile(ledgerPath)
	if err != nil {
		return nil, err
	}
	ledger, err := parseRepairLedger(ledgerPath, ledgerBytes)
	if err != nil || ledger == nil {
		return nil, errors.New("authoritative repair ledger required")
	}
	ledgerSHA := gen3Digest(ledgerBytes)
	if _, err := gen3GSSState(ctx, pool); err != nil {
		return nil, err
	}
	var closed bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM repair_recovery_closed) AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL)`).Scan(&closed); err != nil || !closed {
		return nil, errors.New("exact repair recovery must be closed and drained")
	}
	var work []collation.HourWork
	for _, t := range roster {
		var id int64
		var sha string
		var raw []byte
		if err := pool.QueryRow(ctx, `SELECT id,manifest_sha256,manifest FROM recording_collation_hours
  WHERE hour_id=$1 AND generation=2 AND batch_id=$2 AND status=$3 AND excluded_clip_count=$4`, t.HourID, gen3OldBatch, t.Status, t.Excluded).Scan(&id, &sha, &raw); err != nil {
			return nil, fmt.Errorf("predecessor %s not exact", t.HourID)
		}
		var old collation.HourManifest
		if err := json.Unmarshal(raw, &old); err != nil {
			return nil, err
		}
		if err := old.Validate(); err != nil {
			return nil, err
		}
		if err := gen3PredecessorUnserved(ctx, pool, id); err != nil {
			return nil, err
		}
		rec, err := loadCollationRecording(ctx, pool, old.RecordingID)
		if err != nil {
			return nil, err
		}
		if rec.namingProfile != string(recordingnaming.ProfilePlazaHourlyV1) || rec.timezone != old.Timezone {
			return nil, errors.New("gen3 naming or timezone differs")
		}
		catalog, err := loadCollationClips(ctx, pool, old.RecordingID, old.ScheduledStart, old.ScheduledEnd, nil, rec.clipSeconds)
		if err != nil {
			return nil, err
		}
		byID := map[int64]collation.Clip{}
		for _, c := range catalog {
			byID[c.ClipID] = c
		}
		if len(catalog) != len(old.Clips) {
			return nil, fmt.Errorf("predecessor %s catalog count changed", t.HourID)
		}
		var clips []collation.Clip
		for _, d := range old.Clips {
			c, ok := byID[d.Clip.ClipID]
			if !ok || c.ObjectKey != d.Clip.ObjectKey || c.SizeBytes != d.Clip.SizeBytes || c.SHA256 != d.Clip.SHA256 || !c.StartUTC.Equal(d.Clip.StartUTC) || !c.EndUTC.Equal(d.Clip.EndUTC) {
				return nil, errors.New("predecessor original identity changed")
			}
			sources, err := repairedSources([]collation.Clip{c}, ledger)
			if err != nil {
				return nil, err
			}
			fixed := sources[0]
			if fixed.ObjectKey != c.ObjectKey {
				var exact bool
				if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM repair_recovery_scope WHERE clip_id=$1 AND original_key=$2 AND original_size=$3 AND original_sha256=$4 AND repaired_key=$5 AND repaired_size=$6 AND repaired_sha256=$7)`, c.ClipID, c.ObjectKey, c.SizeBytes, c.SHA256, fixed.ObjectKey, fixed.SizeBytes, fixed.SHA256).Scan(&exact); err != nil || !exact {
					return nil, errors.New("repaired source is outside exact approved scope")
				}
				fixed.RepairedFrom = &collation.OriginalIdentity{ObjectKey: c.ObjectKey, SizeBytes: c.SizeBytes, SHA256: c.SHA256}
			} else if d.Disposition != "included" {
				return nil, errors.New("predecessor contains an exclusion without a repair")
			}
			if fixed.Purged || fixed.KnownBroken {
				return nil, errors.New("gen3 source unavailable")
			}
			clips = append(clips, fixed)
		}
		hour, err := collation.HourIDForGeneration(collation.Gen3BatchID, old.RecordingID, old.LocalDate, old.DeliveryHour, collation.Gen3)
		if err != nil {
			return nil, err
		}
		work = append(work, collation.HourWork{BatchID: collation.Gen3BatchID, HourID: hour, RecordingID: old.RecordingID, Timezone: rec.timezone, LocalDate: old.LocalDate, DeliveryHour: old.DeliveryHour, ScheduledStart: old.ScheduledStart, ScheduledEnd: old.ScheduledEnd, NamingProfile: rec.namingProfile, FolderName: rec.folderName, Metadata: rec.metadata, Clips: clips, Supersession: &collation.Supersession{PredecessorID: id, PredecessorManifestSHA256: sha, RepairLedgerSHA256: ledgerSHA}})
	}
	return work, nil
}
func gen3ManifestMatchesWork(w collation.HourWork, m collation.HourManifest) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if m.Generation != 3 || w.Restore != nil || w.Supersession == nil || m.Supersession == nil || *m.Supersession != *w.Supersession || m.HourID != w.HourID || m.RecordingID != w.RecordingID || m.LocalDate != w.LocalDate || m.DeliveryHour != w.DeliveryHour || m.Timezone != w.Timezone || !m.ScheduledStart.Equal(w.ScheduledStart) || !m.ScheduledEnd.Equal(w.ScheduledEnd) || len(m.Clips) != len(w.Clips) || m.SeamPolicy != collation.DefaultSeamPolicy() {
		return errors.New("gen3 manifest differs from exact worklist")
	}
	byID := map[int64][]byte{}
	for _, c := range w.Clips {
		b, _ := json.Marshal(c)
		byID[c.ClipID] = b
	}
	for _, d := range m.Clips {
		b, _ := json.Marshal(d.Clip)
		if !bytes.Equal(b, byID[d.Clip.ClipID]) {
			return errors.New("gen3 manifest source differs from worklist")
		}
	}
	for _, p := range m.Outputs {
		rel, err := collation.DeliveryPath(w, p.StartUTC, p.EndUTC, p.Part, p.Parts)
		if err != nil || rel != p.NASRelativePath {
			return errors.New("gen3 NAS delivery path differs")
		}
	}
	return nil
}
func verifyGen3Local(path string, n int64, sha string) (*os.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() != n {
		return nil, errors.New("gen3 exact local size mismatch")
	}
	h := sha256.New()
	count, err := io.Copy(h, io.LimitReader(f, n+1))
	if err != nil || count != n || hex.EncodeToString(h.Sum(nil)) != sha {
		return nil, errors.New("gen3 exact local SHA mismatch")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	ok = true
	return f, nil
}
func gen3LocalBundle(w collation.HourWork, dir string) (gen3Bundle, error) {
	b := gen3Bundle{Work: w}
	expected, err := collation.HourIDForGeneration(w.BatchID, w.RecordingID, w.LocalDate, w.DeliveryHour, collation.Gen3)
	if err != nil || expected != w.HourID {
		return b, errors.New("not exact gen3 work")
	}
	b.Body, err = os.ReadFile(filepath.Join(dir, filepath.FromSlash(collation.ManifestKey(w.BatchID, w.HourID))))
	if err != nil {
		return b, err
	}
	b.SHA = gen3Digest(b.Body)
	if err := json.Unmarshal(b.Body, &b.Manifest); err != nil {
		return b, err
	}
	if err := gen3ManifestMatchesWork(w, b.Manifest); err != nil {
		return b, err
	}
	for _, o := range b.Manifest.Outputs {
		f, err := verifyGen3Local(filepath.Join(dir, filepath.FromSlash(o.ObjectKey)), o.SizeBytes, o.SHA256)
		if err != nil {
			return b, err
		}
		f.Close()
	}
	return b, nil
}
func gen3Endpoint(ctx context.Context, pool *pgxpool.Pool, client *r2.Client) (string, error) {
	endpoint := client.EndpointSHA256()
	var ok bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM r2_retirement_writer_fences WHERE bucket=$1 AND endpoint_sha256=$2)`, client.Bucket(), endpoint).Scan(&ok); err != nil || !ok || client.Bucket() != "stoarama" {
		return "", errors.New("gen3 exact bucket/endpoint fence unavailable")
	}
	return endpoint, nil
}
func gen3Preflight(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, b *gen3Bundle, proof gen3GSS) error {
	var err error
	b.Endpoint, err = gen3Endpoint(ctx, pool, client)
	if err != nil {
		return err
	}

	var installed, first bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('collation_gen3_approvals') IS NOT NULL`).Scan(&installed); err != nil {
		return err
	}
	first = true
	if installed {
		if err := pool.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM collation_gen3_approvals)`).Scan(&first); err != nil {
			return err
		}
	}
	if first {
		if err := requireFreshRecoveryBatch(ctx, pool, collation.R2Store{Client: client.StrictCollationGen3Read()}, collation.Gen3BatchID); err != nil {
			return err
		}
	}

	g, err := gen3GSSState(ctx, pool)
	if err != nil {
		return err
	}
	if !gen3SameBase(g, proof) || !collationSHA256.MatchString(proof.Proof.LiveRegistrySHA) || !collationSHA256.MatchString(proof.Proof.RollbackRegistrySHA) || !collationSHA256.MatchString(proof.Proof.ExternalSnapshotSHA) {
		return errors.New("exact current/rollback external proof required")
	}
	b.GSS = proof
	if err := gen3CustodyPreflight(ctx, pool, b.Work.Supersession.PredecessorID); err != nil {
		return err
	}
	if err := gen3PredecessorUnserved(ctx, pool, b.Work.Supersession.PredecessorID); err != nil {
		return err
	}
	var exact bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM recording_collation_hours WHERE id=$1 AND generation=2 AND batch_id=$2 AND manifest_sha256=$3)
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)
 AND EXISTS(SELECT 1 FROM repair_recovery_closed)`, b.Work.Supersession.PredecessorID, gen3OldBatch, b.Work.Supersession.PredecessorManifestSHA256).Scan(&exact); err != nil || !exact {
		return errors.New("gen3 predecessor, repair closure or writer drain differs")
	}
	keys := []string{collation.ManifestKey(b.Work.BatchID, b.Work.HourID)}
	for _, p := range b.Manifest.Outputs {
		keys = append(keys, p.ObjectKey)
		var taken bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM recording_collation_outputs WHERE nas_relative_path=$1)`, p.NASRelativePath).Scan(&taken); err != nil || taken {
			return errors.New("gen3 NAS path already registered")
		}
	}
	for _, key := range keys {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT collation_v2_recovery_new_key($1) AND NOT collation_v2_recovery_retirement_pending($1)
   AND NOT EXISTS(SELECT 1 FROM storage_survivor_reservations WHERE store='r2' AND location=$1)`, key).Scan(&ok); err != nil || !ok {
			return errors.New("gen3 key conflicts with catalog or retirement")
		}
		if absent, err := client.CollationGen3Absent(ctx, key); err != nil || !absent {
			return errors.New("gen3 key must be absent before approval")
		}
	}
	return nil
}
func gen3CustodyPreflight(ctx context.Context, pool *pgxpool.Pool, id int64) error {
	var good bool
	err := pool.QueryRow(ctx, `WITH p AS (SELECT h.*,r.stream_id FROM recording_collation_hours h JOIN recordings r ON r.id=h.recording_id WHERE h.id=$1),
 clips AS (SELECT (x->'clip'->>'clip_id')::bigint id FROM p CROSS JOIN LATERAL jsonb_array_elements(p.manifest->'clips') x),
 parts AS (SELECT o.* FROM recording_collation_outputs o WHERE o.collation_hour_id=$1)
 SELECT EXISTS(SELECT 1 FROM p WHERE coalesce(jsonb_array_length(p.manifest->'outputs'),-1)=(SELECT count(*) FROM parts)
 AND NOT EXISTS(SELECT 1 FROM parts o WHERE NOT EXISTS(SELECT 1 FROM jsonb_array_elements(p.manifest->'outputs') x
  WHERE (x->>'part')::int=o.part AND (x->>'parts')::int=o.parts AND x->>'object_key'=o.object_key
  AND (x->>'size_bytes')::bigint=o.size_bytes AND x->>'sha256'=o.sha256 AND x->>'nas_relative_path'=o.nas_relative_path
  AND (x->>'start_utc')::timestamptz=o.start_at AND (x->>'end_utc')::timestamptz=o.end_at
  AND abs(extract(epoch FROM ((x->>'r2_verified_at')::timestamptz-o.r2_verified_at)))<=0.000001
  AND ARRAY(SELECT i::bigint FROM jsonb_array_elements_text(x->'source_clip_ids') i)=o.source_clip_ids))
 AND ((p.status='quarantine_only' AND jsonb_array_length(p.manifest->'outputs')=0) OR
  (p.status='collated' AND jsonb_array_length(p.manifest->'outputs')>0)))
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams f JOIN p ON p.stream_id=f.stream_id)
 AND NOT EXISTS(SELECT 1 FROM nas_r2_copy_items i WHERE i.state IN ('pending','leased')
  AND ((i.kind='raw' AND i.source_id IN(SELECT id FROM clips)) OR (i.kind='collated' AND i.source_id IN(SELECT id FROM parts))))
 AND NOT EXISTS(SELECT 1 FROM nas_restore_requests q WHERE (q.state IN ('pending','leased') OR q.put_expires_at>clock_timestamp())
  AND (q.clip_id IN(SELECT id FROM clips) OR q.output_id IN(SELECT id FROM parts)))
 AND NOT EXISTS(SELECT 1 FROM p JOIN nas_cleanup_day_units u ON u.stream_id=p.stream_id AND u.local_date=p.local_date
  JOIN nas_cleanup_day_plans plan ON plan.id=u.plan_id WHERE u.state IN ('pending','permitted') AND plan.mode<>'retired')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_source_holds h JOIN nas_cleanup_plans plan ON plan.id=h.plan_id
  WHERE h.clip_id IN(SELECT id FROM clips) AND plan.mode<>'retired')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_items i JOIN nas_cleanup_plans plan ON i.plan_id=plan.id
  CROSS JOIN LATERAL (SELECT plan.manifest->(i.ordinal-1) x) item
  WHERE plan.mode<>'retired' AND i.state IN ('pending','leased','would_delete','delete_issued','unverified')
   AND ((item.x->>'kind'='raw' AND (item.x->>'source_id')::bigint IN(SELECT id FROM clips))
    OR (item.x->>'kind'='collated' AND (item.x->>'source_id')::bigint IN(SELECT id FROM parts))))
 AND NOT EXISTS(SELECT 1 FROM delivery_nas_handoff_outputs d WHERE d.output_id IN(SELECT id FROM parts))
 AND NOT EXISTS(SELECT 1 FROM recording_clips c WHERE c.id IN(SELECT id FROM clips)
  AND (collation_v2_recovery_retirement_pending(c.object_key) OR collation_v2_recovery_retirement_pending('repaired/'||c.object_key)
   OR EXISTS(SELECT 1 FROM storage_survivor_reservations r WHERE r.store='r2' AND r.location IN(c.object_key,'repaired/'||c.object_key))))
 AND NOT EXISTS(SELECT 1 FROM parts o WHERE collation_v2_recovery_retirement_pending(o.object_key)
  OR EXISTS(SELECT 1 FROM storage_survivor_reservations r WHERE r.store='r2' AND r.location=o.object_key))`, id).Scan(&good)
	if err != nil || !good {
		return errors.New("gen3 predecessor output roster or conflicting NAS work not clear")
	}
	return nil
}

func gen3ApprovalDigest(b gen3Bundle) string {
	// Stable proof binds exact local manifest, predecessor, and the live/rollback
	// roster. Byte content is separately bound by b.SHA.
	v := struct {
		Hour, SHA, Endpoint string
		Supersession        *collation.Supersession
		GSS                 gen3GSS
	}{b.Work.HourID, b.SHA, b.Endpoint, b.Work.Supersession, b.GSS}
	raw, _ := json.Marshal(v)
	return gen3Digest(raw)
}
func installGen3Approval(ctx context.Context, pool *pgxpool.Pool, b gen3Bundle, apply bool, expected string) error {
	digest := gen3ApprovalDigest(b)
	fmt.Printf("gen3 approval hour=%s predecessor=%d parts=%d clips=%d manifest_sha256=%s approval_sha256=%s gss_load=%d live=%s rollback=%s\n", b.Work.HourID, b.Work.Supersession.PredecessorID, len(b.Manifest.Outputs), len(b.Manifest.Clips), b.SHA, digest, b.GSS.LoadID, b.GSS.Live, b.GSS.Rollback)
	fmt.Printf("gen3 external live_registry_sha256=%s rollback_registry_sha256=%s snapshot_sha256=%s\n", b.GSS.Proof.LiveRegistrySHA, b.GSS.Proof.RollbackRegistrySHA, b.GSS.Proof.ExternalSnapshotSHA)
	if !apply {
		return nil
	}
	if expected != digest {
		return errors.New("gen3 exact reviewed approval digest required")
	}
	_, err := pool.Exec(ctx, `INSERT INTO collation_gen3_approvals(hour_id,predecessor_id,predecessor_manifest_sha256,repair_ledger_sha256,manifest_bytes,manifest_sha256,manifest,gss_load_id,gss_generations_sha256,live_generation,rollback_generation,live_registry_sha256,rollback_registry_sha256,external_snapshot_sha256,endpoint_sha256)
 VALUES($1,$2,$3,$4,$5,$6,convert_from($5,'UTF8')::jsonb,$7,$8,$9,$10,$11,$12,$13,$14)`, b.Work.HourID, b.Work.Supersession.PredecessorID, b.Work.Supersession.PredecessorManifestSHA256, b.Work.Supersession.RepairLedgerSHA256, b.Body, b.SHA, b.GSS.LoadID, b.GSS.Generations, b.GSS.Live, b.GSS.Rollback, b.GSS.Proof.LiveRegistrySHA, b.GSS.Proof.RollbackRegistrySHA, b.GSS.Proof.ExternalSnapshotSHA, b.Endpoint)
	return err
}
func loadGen3Approval(ctx context.Context, pool *pgxpool.Pool, w collation.HourWork) (gen3Bundle, error) {
	b := gen3Bundle{Work: w}
	if err := pool.QueryRow(ctx, `SELECT manifest_bytes,manifest_sha256,gss_load_id,gss_generations_sha256,live_generation,rollback_generation,live_registry_sha256,rollback_registry_sha256,external_snapshot_sha256,endpoint_sha256 FROM collation_gen3_approvals WHERE hour_id=$1`, w.HourID).Scan(&b.Body, &b.SHA, &b.GSS.LoadID, &b.GSS.Generations, &b.GSS.Live, &b.GSS.Rollback, &b.GSS.Proof.LiveRegistrySHA, &b.GSS.Proof.RollbackRegistrySHA, &b.GSS.Proof.ExternalSnapshotSHA, &b.Endpoint); err != nil {
		return b, err
	}
	if gen3Digest(b.Body) != b.SHA {
		return b, errors.New("approved gen3 manifest bytes changed")
	}
	if err := json.Unmarshal(b.Body, &b.Manifest); err != nil {
		return b, err
	}
	return b, gen3ManifestMatchesWork(w, b.Manifest)
}
func gen3Publish(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, b gen3Bundle, dir string, proof gen3GSS) error {
	endpoint, err := gen3Endpoint(ctx, pool, client)
	if err != nil || endpoint != b.Endpoint {
		return errors.New("gen3 publication endpoint differs")
	}
	var drained bool
	if err := pool.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)`).Scan(&drained); err != nil || !drained {
		return errors.New("gen3 publish requires drained writer intents")
	}
	if err := gen3CustodyPreflight(ctx, pool, b.Work.Supersession.PredecessorID); err != nil {
		return err
	}
	if err := gen3PredecessorUnserved(ctx, pool, b.Work.Supersession.PredecessorID); err != nil {
		return err
	}
	g, err := gen3GSSState(ctx, pool)
	if err != nil || !gen3SameBase(g, b.GSS) || proof != b.GSS {
		return errors.New("gen3 GSS evidence changed")
	}
	bound, release, err := client.BeginCollationGen3Publication(ctx, b.Work.HourID)
	if err != nil {
		return err
	}
	defer release()
	for _, o := range b.Manifest.Outputs {
		f, err := verifyGen3Local(filepath.Join(dir, filepath.FromSlash(o.ObjectKey)), o.SizeBytes, o.SHA256)
		if err != nil {
			return err
		}
		_, _, err = bound.PutReaderIfAbsentVerified(ctx, o.ObjectKey, "video/mp4", f, o.SizeBytes, o.SHA256)
		f.Close()
		if err != nil {
			return err
		}
	}
	_, _, err = bound.PutReaderIfAbsentVerified(ctx, collation.ManifestKey(b.Work.BatchID, b.Work.HourID), "application/json", bytes.NewReader(b.Body), int64(len(b.Body)), b.SHA)
	return err
}
func gen3Register(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, b gen3Bundle, apply bool, proof gen3GSS) error {
	endpoint, err := gen3Endpoint(ctx, pool, client)
	if err != nil || endpoint != b.Endpoint {
		return errors.New("gen3 registration endpoint differs")
	}
	if proof != b.GSS {
		return errors.New("gen3 external live/rollback proof changed")
	}
	m := b.Manifest
	key := collation.ManifestKey(m.BatchID, m.HourID)
	if _, err := client.VerifyCollationGen3Exact(ctx, key, int64(len(b.Body)), b.SHA); err != nil {
		return err
	}
	times := make([]time.Time, len(m.Outputs))
	for i, o := range m.Outputs {
		_, err := client.VerifyCollationGen3Exact(ctx, o.ObjectKey, o.SizeBytes, o.SHA256)
		if err != nil {
			return err
		}
		// Use the DB clock after successful exact readback, not a predated manifest time.
		if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&times[i]); err != nil {
			return err
		}
	}
	joins, splits := 0, 0
	for _, s := range m.Seams {
		if s.Decision == collation.DecisionJoin {
			joins++
		} else {
			splits++
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO recording_collation_hours(hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 supersedes_collation_hour_id,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,$2,3,$3,$4::date,$5,'collated',$6,$7,$8,convert_from($9::bytea,'UTF8')::jsonb,$10,$10,0,$11,$12) RETURNING id`,
		m.HourID, m.BatchID, m.RecordingID, m.LocalDate, m.DeliveryHour, m.Supersession.PredecessorID, key, b.SHA, b.Body, len(m.Clips), joins, splits).Scan(&id); err != nil {
		return err
	}
	for i, o := range m.Outputs {
		if _, err := tx.Exec(ctx, `INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, id, o.Part, o.Parts, o.ObjectKey, o.NASRelativePath, o.SizeBytes, o.SHA256, o.StartUTC, o.EndUTC, o.SourceClipIDs, times[i]); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, "SET CONSTRAINTS collation_gen3_complete IMMEDIATE"); err != nil {
		return err
	}
	if apply {
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	fmt.Printf("gen3 registration hour=%s verified_parts=%d full_clips=%d applied=%t\n", m.HourID, len(m.Outputs), len(m.Clips), apply)
	return nil
}

func runCollationGen3(ctx context.Context, cfg config.Config, command string, args []string) {
	fs := flag.NewFlagSet(command, flag.ExitOnError)
	roster := fs.String("roster", "", "exact reviewed predecessor TSV")
	ledger := fs.String("repair-ledger", "", "authoritative ledger snapshot")
	output := fs.String("out", "", "local worklist output")
	predecessor := fs.String("predecessor-hour-id", "", "optional exact reviewed predecessor for read-only gen3-plan")
	worklist := fs.String("worklist", "", "local gen3 worklist (one hour for approval/publication)")
	dir := fs.String("local-dir", "", "local prepublication build root")
	apply := fs.Bool("apply", false, "explicitly apply (default read-only/dry-run)")
	expected := fs.String("approval-sha256", "", "exact reviewed approval digest")
	intent := fs.Int64("intent-id", 0, "one exact gen3 intent to settle by full readback")
	_ = fs.Parse(args)
	if *predecessor != "" && command != "gen3-plan" {
		log.Fatal("--predecessor-hour-id only applies to gen3-plan")
	}
	pool, err := repairPool(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	client := mustArchiveR2Client(ctx, cfg, pool)
	if command == "gen3-settle" {
		if !*apply || *intent <= 0 {
			log.Fatal("explicit --apply and exact --intent-id required")
		}
		if err := client.SettleCollationGen3Intent(ctx, *intent); err != nil {
			log.Fatal(err)
		}
		return
	}
	if command == "gen3-plan" {
		if *roster == "" || *ledger == "" || *output == "" || *apply {
			log.Fatal("gen3-plan requires --roster --repair-ledger --out (read only)")
		}
		targets, err := readGen3Roster(*roster)
		if err != nil {
			log.Fatal(err)
		}
		if *predecessor != "" {
			targets, err = selectGen3Target(targets, *predecessor)
			if err != nil {
				log.Fatal(err)
			}
		}
		work, err := planGen3(ctx, pool, targets, *ledger)
		if err != nil {
			log.Fatal(err)
		}
		if err := writeWorklist(*output, work); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("planned exact gen3 hours=%d\n", len(work))
		return
	}
	f, err := os.Open(*worklist)
	if err != nil {
		log.Fatal(err)
	}
	work, err := collation.ReadWorklist(f)
	f.Close()
	if err != nil || len(work) != 1 {
		log.Fatal("one exact local gen3 hour worklist required")
	}
	w := work[0]
	if w.Supersession == nil {
		log.Fatal("exact gen3 predecessor absent")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		log.Fatal(err)
	}
	release, err := acquireGen3GSSLock(filepath.Join(home, "stoarama-gss-freeze"))
	if err != nil {
		log.Fatal(err)
	}
	defer release()
	proof, err := gen3ExternalProof(ctx, pool, client, w.Supersession.PredecessorID)
	if err != nil {
		log.Fatal(err)
	}
	publisher, err := os.ReadFile(filepath.Join(home, "stoarama-gss-freeze", "gss_gen.py"))
	if err != nil {
		log.Fatal("GSS publisher unavailable")
	}
	publisherSHA := gen3Digest(publisher)
	if (*apply || command == "gen3-register") && publisherSHA != gen3PublisherSHA {
		log.Fatal("reviewed GSS dependency-aware publisher not installed")
	}
	proof.Proof.ExternalSnapshotSHA = gen3Digest([]byte(proof.Proof.ExternalSnapshotSHA + publisherSHA))

	switch command {
	case "gen3-approve":
		if *roster == "" || *ledger == "" || *dir == "" {
			log.Fatal("gen3-approve requires --roster --repair-ledger --local-dir")
		}
		targets, err := readGen3Roster(*roster)
		if err != nil {
			log.Fatal(err)
		}
		var old string
		if w.Supersession == nil {
			log.Fatal("missing gen3 predecessor")
		}
		if err := pool.QueryRow(ctx, `SELECT hour_id FROM recording_collation_hours WHERE id=$1`, w.Supersession.PredecessorID).Scan(&old); err != nil {
			log.Fatal("predecessor absent")
		}
		selected, err := selectGen3Target(targets, old)
		if err != nil {
			log.Fatal(err)
		}
		fresh, err := planGen3(ctx, pool, selected, *ledger)
		if err != nil {
			log.Fatal(err)
		}
		got, _ := json.Marshal(w)
		want, _ := json.Marshal(fresh[0])
		if !bytes.Equal(got, want) {
			log.Fatal("gen3 worklist no longer equals authoritative plan")
		}
		b, err := gen3LocalBundle(w, *dir)
		if err != nil {
			log.Fatal(err)
		}
		if err := gen3Preflight(ctx, pool, client, &b, proof); err != nil {
			log.Fatal(err)
		}
		if err := installGen3Approval(ctx, pool, b, *apply, *expected); err != nil {
			log.Fatal(err)
		}
	case "gen3-publish":
		if !*apply {
			log.Fatal("gen3-publish requires explicit --apply")
		}
		b, err := loadGen3Approval(ctx, pool, w)
		if err != nil {
			log.Fatal(err)
		}
		local, err := gen3LocalBundle(w, *dir)
		if err != nil || local.SHA != b.SHA {
			log.Fatal("local build differs from exact approval")
		}
		if err := gen3Publish(ctx, pool, client, b, *dir, proof); err != nil {
			log.Fatal(err)
		}
	case "gen3-register":
		b, err := loadGen3Approval(ctx, pool, w)
		if err != nil {
			log.Fatal(err)
		}
		if err := gen3Register(ctx, pool, client, b, *apply, proof); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("unknown gen3 command")
	}
}
