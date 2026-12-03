package kearchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type RegisteredPart struct {
	ID         int64      `json:"id,omitempty"`
	Kind       OutputKind `json:"kind"`
	Ordinal    int        `json:"ordinal"`
	Media      Object     `json:"media"`
	Proof      Object     `json:"proof"`
	ClipIDs    []int64    `json:"clip_ids"`
	Instrument string     `json:"instrument"`
	Bound      RuleBound  `json:"measured_rule_bound"`
}
type RegisteredUnit struct {
	ID             int64            `json:"id,omitempty"`
	ProducerUnitID string           `json:"producer_unit_id"`
	ReceiptSHA256  string           `json:"receipt_sha256"`
	SourceIDs      []int64          `json:"source_ids"`
	RawSingletons  []int64          `json:"raw_singletons"`
	Parts          []RegisteredPart `json:"parts"`
}
type FenceIdentity struct {
	ActivatedAt    time.Time `json:"activated_at"`
	DrainNotBefore time.Time `json:"drain_not_before"`
}

func (f FenceIdentity) equal(g FenceIdentity) bool {
	return f.ActivatedAt.Equal(g.ActivatedAt) && f.DrainNotBefore.Equal(g.DrainNotBefore)
}

type RegistrationReport struct {
	Disposition           string           `json:"disposition"`
	BatchID               int64            `json:"batch_id,omitempty"`
	BundleSHA256          string           `json:"bundle_sha256"`
	RecordingID           int64            `json:"recording_id"`
	LocalDate             string           `json:"local_date"`
	Fence                 FenceIdentity    `json:"fence"`
	Counts                Counts           `json:"counts"`
	MediaTB               string           `json:"media_tb_decimal"`
	PotentialRawCatalogTB string           `json:"potential_raw_catalog_tb_not_eligible"`
	Units                 []RegisteredUnit `json:"units"`
	NonActions            []string         `json:"explicit_non_actions"`
}

func decimalTB(n int64) string {
	return fmt.Sprintf("%d.%012d", n/1_000_000_000_000, n%1_000_000_000_000)
}
func reportFor(v ValidatedBundle) RegistrationReport {
	r := RegistrationReport{
		Disposition: "dry_run_verified_not_registered", BundleSHA256: v.SHA256, RecordingID: v.Bundle.RecordingID, LocalDate: v.Bundle.LocalDate,
		Counts: v.Counts, MediaTB: decimalTB(v.Counts.MediaBytes), PotentialRawCatalogTB: decimalTB(v.Counts.CoveredRawBytes),
		NonActions: []string{"not delivery or Best-14", "not a continuity certification", "no survivor refresh or deletion eligibility", "no R2 or NAS writes or deletes"},
	}
	for _, u := range v.Units {
		ru := RegisteredUnit{ProducerUnitID: u.Receipt.Unit.UnitID, ReceiptSHA256: u.Evidence.ReceiptSHA256, SourceIDs: u.Receipt.Unit.IDs(), RawSingletons: u.Receipt.Singletons}
		for i, p := range u.Receipt.Parts {
			ru.Parts = append(ru.Parts, RegisteredPart{Kind: Kind, Ordinal: i + 1, Media: p.Object, Proof: p.Proof, ClipIDs: p.Members, Instrument: u.Instrument.ID, Bound: u.Instrument.RuleBound})
		}
		r.Units = append(r.Units, ru)
	}
	return r
}

// Register never performs R2 writes. Dry-run uses read-only transactions;
// apply independently repeats verification, then commits one bounded batch
// atomically. Errors return no committed output IDs.
func Register(ctx context.Context, pool *pgxpool.Pool, store Reader, raw []byte, expected string, apply bool, reviewRef string) (RegistrationReport, error) {
	var zero RegistrationReport
	if apply && (strings.TrimSpace(reviewRef) == "" || len(reviewRef) > 1024) {
		return zero, errors.New("apply requires the exact reviewed bundle digest and review reference")
	}
	if !apply && reviewRef != "" {
		return zero, errors.New("review reference is only used with apply")
	}
	p, err := LoadPolicy()
	if err != nil {
		return zero, err
	}
	v, err := ParseBundle(raw, expected, p)
	if err != nil {
		return zero, err
	}
	if store.Bucket() != Bucket || store.EndpointSHA256() != v.Bundle.EndpointSHA256 {
		return zero, errors.New("wrong R2 bucket or endpoint")
	}
	// Refuse missing schema, hold, policy or fence before any R2 reads.
	var fence FenceIdentity
	if err = withTx(ctx, pool, false, func(tx pgx.Tx) error {
		if err := checkPolicy(ctx, tx, v.Bundle, p); err != nil {
			return err
		}
		fence, err = readFence(ctx, tx, v.Bundle)
		if err != nil {
			return err
		}
		return checkCatalog(ctx, tx, v, false)
	}); err != nil {
		return zero, err
	}
	if err = VerifyR2(ctx, store, &v, p); err != nil {
		return zero, err
	}
	rep := reportFor(v)
	rep.Fence = fence
	err = withTx(ctx, pool, apply, func(tx pgx.Tx) error {
		if apply {
			// Short final transaction only. No network under the catalog epoch
			// and existing cleanup admission guard; contention refuses.
			if _, err := tx.Exec(ctx, `SELECT ke_archive_lock_catalog($1,$2,$3,$4)`, v.Bundle.Bucket, v.Bundle.EndpointSHA256, fence.ActivatedAt, fence.DrainNotBefore); err != nil {
				return err
			}
		}
		current, err := readFence(ctx, tx, v.Bundle)
		if err != nil {
			return err
		}
		if !fence.equal(current) {
			return errors.New("writer fence generation changed during verification")
		}
		if err := checkPolicy(ctx, tx, v.Bundle, p); err != nil {
			return err
		}
		if err := checkCatalog(ctx, tx, v, apply); err != nil {
			return err
		}
		replay, err := checkReplay(ctx, tx, v, &rep)
		if err != nil {
			return err
		}
		if replay {
			rep.Disposition = "already_registered_archive_only"
			return nil
		}
		if !apply {
			return nil
		}
		if err := insertBatch(ctx, tx, v, reviewRef, &rep); err != nil {
			return err
		}
		rep.Disposition = "registered_archive_only"
		return nil
	})
	if err != nil {
		return zero, err
	}
	return rep, nil
}

func withTx(ctx context.Context, pool *pgxpool.Pool, write bool, fn func(pgx.Tx) error) error {
	mode := pgx.ReadOnly
	if write {
		mode = pgx.ReadWrite
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: mode})
	if err != nil {
		return fmt.Errorf("open archive catalog transaction: %w", err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='120s'; SET LOCAL idle_in_transaction_session_timeout='120s'"); err != nil {
		return err
	}
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func readFence(ctx context.Context, tx pgx.Tx, b Bundle) (FenceIdentity, error) {
	var f FenceIdentity
	err := tx.QueryRow(ctx, `SELECT activated_at,drain_not_before FROM r2_retirement_writer_fences WHERE bucket=$1 AND endpoint_sha256=$2`, b.Bucket, b.EndpointSHA256).Scan(&f.ActivatedAt, &f.DrainNotBefore)
	if err != nil {
		return f, fmt.Errorf("exact active writer fence: %w", err)
	}
	return f, nil
}

func checkPolicy(ctx context.Context, tx pgx.Tx, b Bundle, p Policy) error {
	var guard bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM r2_retirement_writer_fences WHERE bucket=$1 AND endpoint_sha256=$2)
 AND EXISTS(SELECT 1 FROM r2_owner_keep_prefixes WHERE bucket=$1 AND prefix=$3)`, b.Bucket, b.EndpointSHA256, Prefix).Scan(&guard)
	if err != nil {
		return fmt.Errorf("archive protection/fence check: %w", err)
	}
	if !guard {
		return errors.New("archive requires exact active R2 fence and owner-prefix hold")
	}
	rows, err := tx.Query(ctx, `SELECT instrument::text,per_join_upper_pct::float8,skips_joined,skips,controls_joined,controls,instrument_record FROM ke_archive_instrument_bounds`)
	if err != nil {
		return fmt.Errorf("archive registration schema/policy unavailable: %w", err)
	}
	n := 0
	for rows.Next() {
		var name string
		var rb RuleBound
		var raw []byte
		if err = rows.Scan(&name, &rb.PerJoinUpperPct, &rb.SkipsJoined, &rb.Skips, &rb.ControlsJoined, &rb.Controls, &raw); err != nil {
			rows.Close()
			return err
		}
		var rec InstrumentRecord
		if !equalJSON(raw, p.doc.InstrumentRecords[name]) || json.Unmarshal(raw, &rec) != nil || rec.RuleBound != rb {
			rows.Close()
			return errors.New("database instrument policy differs")
		}
		n++
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	if n != len(p.doc.InstrumentRecords) {
		return errors.New("database instrument policy count differs")
	}
	var releases map[string]string
	if err = tx.QueryRow(ctx, `SELECT coalesce(jsonb_object_agg(release_sha256,instrument::text),'{}') FROM ke_archive_releases`).Scan(&releases); err != nil {
		return err
	}
	if len(releases) != len(p.doc.Releases) || releases[CloudRelease] != CloudInstrument {
		return errors.New("database release policy differs")
	}
	var keys []string
	var ids []int64
	if err = tx.QueryRow(ctx, `SELECT ARRAY(SELECT object_key FROM ke_archive_incident_keys ORDER BY object_key),ARRAY(SELECT clip_id FROM ke_archive_incident_clips ORDER BY clip_id)`).Scan(&keys, &ids); err != nil {
		return err
	}
	if !slices.Equal(keys, p.incident.Keys) || !slices.Equal(ids, p.incident.ClipIDs) {
		return errors.New("database permanent incident denylist differs")
	}
	return nil
}

// Recheck catalog identities, not merely clip IDs. The apply path takes all
// source locks in deterministic order after the existing epoch and shared
// cleanup admission barrier. No global exclusive lock or writer bypass.
func checkCatalog(ctx context.Context, tx pgx.Tx, v ValidatedBundle, lock bool) error {
	var ids []int64
	for _, u := range v.Units {
		ids = append(ids, u.Receipt.Unit.IDs()...)
	}
	slices.Sort(ids)
	if lock {
		var id int64
		if err := tx.QueryRow(ctx, `SELECT id FROM recordings WHERE id=$1 FOR SHARE NOWAIT`, v.Bundle.RecordingID).Scan(&id); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id FROM recording_clips WHERE id=ANY($1) ORDER BY id FOR SHARE NOWAIT`, ids)
		if err != nil {
			return err
		}
		var locked []int64
		for rows.Next() {
			var id int64
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			locked = append(locked, id)
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		if !slices.Equal(ids, locked) {
			return errors.New("source catalog row missing")
		}
	}
	for _, vu := range v.Units {
		u := vu.Receipt.Unit
		hour, err := time.Parse("2006-01-02T15-0700", u.LocalHour)
		if err != nil {
			return err
		}
		clips, err := json.Marshal(u.Clips)
		if err != nil {
			return err
		}
		var valid bool
		err = tx.QueryRow(ctx, `SELECT clock_timestamp()>=$5 AND EXISTS(
    SELECT 1 FROM recordings r JOIN nas_media_keep20_windows w ON w.stream_id=r.stream_id
    WHERE r.id=$1 AND r.account_id=47 AND r.stream_id=$2 AND r.cron_timezone=$3 AND w.keep_everything
    AND NOT EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams f WHERE f.stream_id=r.stream_id))
   AND NOT EXISTS(
    SELECT 1 FROM jsonb_to_recordset($4::jsonb) AS e(clip_id bigint,object_key text,size_bytes bigint,sha256 text,etag text,start_us bigint,end_us bigint,
       recording_job_id bigint,capture_sequence bigint,attempt text,lease text,audio_present boolean,nominal_s float8)
    LEFT JOIN recording_clips c ON c.id=e.clip_id
    LEFT JOIN recordings r ON r.id=c.recording_id
    WHERE NOT coalesce(c.recording_id=$1 AND c.bucket=$6 AND encode(sha256(convert_to(rtrim(c.endpoint,'/'),'UTF8')),'hex')=$7
       AND c.purged_at IS NULL AND c.object_key=e.object_key AND c.size_bytes=e.size_bytes AND c.sha256=e.sha256 AND trim(both '"' from c.etag)=e.etag
       AND (extract(epoch FROM c.clip_start_at)*1000000)::bigint=e.start_us AND (extract(epoch FROM c.clip_end_at)*1000000)::bigint=e.end_us
       AND c.recording_job_id IS NOT DISTINCT FROM e.recording_job_id AND c.capture_sequence IS NOT DISTINCT FROM e.capture_sequence
       AND coalesce(c.capture_attempt_id::text,'')=e.attempt AND coalesce(encode(sha256(convert_to(c.capture_lease_token::text,'UTF8')),'hex'),'')=e.lease
       AND c.audio_present=e.audio_present AND coalesce(r.clip_duration_sec,0)::float8=e.nominal_s,false)
       OR nas_cleanup_reference_fenced(e.clip_id)
       OR collation_v2_recovery_retirement_pending(e.object_key)
       OR EXISTS(SELECT 1 FROM r2_object_retirements t WHERE (t.kind='raw' AND t.source_id=e.clip_id) OR (t.bucket=$6 AND t.object_key=e.object_key))
       OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
         WHERE h.recording_id=$1 AND (e.clip_id=ANY(o.source_clip_ids) OR ((extract(epoch FROM o.start_at)*1000000)::bigint<e.end_us AND (extract(epoch FROM o.end_at)*1000000)::bigint>e.start_us)))
   )`, u.RecordingID, u.StreamID, u.Timezone, clips, hour.Add(25*time.Hour), Bucket, v.Bundle.EndpointSHA256).Scan(&valid)
		if err != nil {
			return fmt.Errorf("source catalog check: %w", err)
		}
		if !valid {
			return fmt.Errorf("unit %s: source identity, closed hour, KE protection or collation overlap changed", u.UnitID)
		}
		// The pinned producer marks duplicates across all catalog rows (including
		// purged rows) and never joins across a catalog neighbor it did not include.
		var left, right []int64
		var covered []int64
		var keys []string
		for _, s := range vu.Receipt.Seams {
			if s.Join {
				left = append(left, s.PrevClipID)
				right = append(right, s.NextClipID)
			}
		}
		for _, part := range vu.Receipt.Parts {
			covered = append(covered, part.Members...)
			keys = append(keys, part.Object.Key, part.Proof.Key)
		}
		err = tx.QueryRow(ctx, `SELECT NOT EXISTS(
     SELECT 1 FROM unnest($1::bigint[],$2::bigint[]) j(prev,next)
     JOIN recording_clips a ON a.id=j.prev JOIN recording_clips b ON b.id=j.next
     JOIN recording_clips c ON c.recording_id=a.recording_id
     WHERE (c.clip_start_at,c.id)>(a.clip_start_at,a.id) AND (c.clip_start_at,c.id)<(b.clip_start_at,b.id))
   AND NOT EXISTS(SELECT 1 FROM recording_clips a JOIN recording_clips b ON a.recording_id=b.recording_id AND a.id<>b.id
     AND (a.object_key=b.object_key OR a.sha256=b.sha256) WHERE a.id=ANY($3))
   AND NOT EXISTS(SELECT 1 FROM unnest($4::text[]) k(key) WHERE collation_v2_recovery_retirement_pending(k.key))
   AND NOT EXISTS(SELECT 1 FROM r2_object_retirements WHERE bucket=$5 AND object_key=ANY($4))
   AND NOT EXISTS(SELECT 1 FROM recording_collation_outputs WHERE object_key=ANY($4))`, left, right, covered, keys, Bucket).Scan(&valid)
		if err != nil {
			return err
		}
		if !valid {
			return fmt.Errorf("unit %s: catalog adjacency, duplicate or archive key retirement/overlap changed", u.UnitID)
		}
	}
	return nil
}

func checkReplay(ctx context.Context, tx pgx.Tx, v ValidatedBundle, rep *RegistrationReport) (bool, error) {
	var bID int64
	var raw []byte
	var original FenceIdentity
	err := tx.QueryRow(ctx, `SELECT id,bundle_bytes,fence_activated_at,fence_drain_not_before FROM ke_archive_batches WHERE bundle_sha256=$1`, v.SHA256).Scan(&bID, &raw, &original.ActivatedAt, &original.DrainNotBefore)
	if err == nil {
		if !bytes.Equal(raw, v.Raw) || !rep.Fence.equal(original) {
			return false, errors.New("archive bundle or fence generation replay conflict")
		}
		rep.BatchID = bID
		for i, vu := range v.Units {
			ru := &rep.Units[i]
			var receipt []byte
			if err = tx.QueryRow(ctx, `SELECT id,receipt_bytes FROM ke_archive_units WHERE batch_id=$1 AND producer_unit_id=$2 AND receipt_sha256=$3`, bID, ru.ProducerUnitID, ru.ReceiptSHA256).Scan(&ru.ID, &receipt); err != nil || !bytes.Equal(receipt, vu.Evidence.Receipt) {
				return false, errors.New("registered unit replay mismatch")
			}
			var ids []int64
			if err = tx.QueryRow(ctx, `SELECT ARRAY(SELECT clip_id FROM ke_archive_unit_sources WHERE unit_id=$1 ORDER BY ordinal)`, ru.ID).Scan(&ids); err != nil || !slices.Equal(ids, ru.SourceIDs) {
				return false, errors.New("registered source replay mismatch")
			}
			for j := range ru.Parts {
				rp := &ru.Parts[j]
				var proof []byte
				var members []int64
				err = tx.QueryRow(ctx, `SELECT id,proof_bytes,ARRAY(SELECT clip_id FROM ke_archive_unit_sources s WHERE s.unit_id=p.unit_id AND s.part_ordinal=p.ordinal ORDER BY part_member_ordinal)
     FROM ke_archive_parts p WHERE unit_id=$1 AND ordinal=$2 AND object_key=$3 AND sha256=$4 AND size_bytes=$5 AND etag=$6
     AND proof_key=$7 AND proof_sha256=$8 AND proof_size_bytes=$9 AND proof_etag=$10 AND instrument::text=$11 AND per_join_upper_pct=$12::text::numeric`,
					ru.ID, j+1, rp.Media.Key, rp.Media.SHA256, rp.Media.SizeBytes, rp.Media.ETag, rp.Proof.Key, rp.Proof.SHA256, rp.Proof.SizeBytes, rp.Proof.ETag, rp.Instrument, fmt.Sprintf("%.6f", rp.Bound.PerJoinUpperPct)).Scan(&rp.ID, &proof, &members)
				if err != nil || !bytes.Equal(proof, vu.ProofBytes[j]) || !slices.Equal(members, rp.ClipIDs) {
					return false, errors.New("registered part replay mismatch")
				}
			}
		}
		return true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	var units, keys []string
	var ids []int64
	for _, u := range v.Units {
		units = append(units, u.Receipt.Unit.UnitID)
		ids = append(ids, u.Receipt.Unit.IDs()...)
		for _, p := range u.Receipt.Parts {
			keys = append(keys, p.Object.Key, p.Proof.Key)
		}
	}
	var exists bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM ke_archive_units WHERE producer_unit_id=ANY($1))
 OR EXISTS(SELECT 1 FROM ke_archive_unit_sources WHERE clip_id=ANY($2))
 OR EXISTS(SELECT 1 FROM ke_archive_parts WHERE object_key=ANY($3) OR proof_key=ANY($3))`, units, ids, keys).Scan(&exists)
	if err != nil {
		return false, err
	}
	if exists {
		return false, errors.New("different archive bundle already owns unit, source or key")
	}
	return false, nil
}

func insertBatch(ctx context.Context, tx pgx.Tx, v ValidatedBundle, ref string, rep *RegistrationReport) error {
	b, c := v.Bundle, v.Counts
	err := tx.QueryRow(ctx, `INSERT INTO ke_archive_batches(bundle_sha256,bundle_bytes,recording_id,local_date,bucket,endpoint_sha256,index_sha256,journal_sha256,review_ref,fence_activated_at,fence_drain_not_before,
 unit_count,part_count,source_count,covered_count,media_bytes,proof_bytes,covered_raw_bytes)
 VALUES($1,$2,$3,$4::text::date,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18) RETURNING id`,
		v.SHA256, v.Raw, b.RecordingID, b.LocalDate, b.Bucket, b.EndpointSHA256, b.IndexSHA256, b.JournalSHA256, ref, rep.Fence.ActivatedAt, rep.Fence.DrainNotBefore, c.Units, c.Parts, c.Sources, c.Covered, c.MediaBytes, c.ProofBytes, c.CoveredRawBytes).Scan(&rep.BatchID)
	if err != nil {
		return err
	}
	for i, vu := range v.Units {
		u, r, c := vu.Receipt.Unit, vu.Receipt, vu.Counts
		ru := &rep.Units[i]
		start, end := u.Clips[0].StartUS, u.Clips[0].EndUS
		by := map[int64]Clip{}
		for _, clip := range u.Clips {
			by[clip.ClipID] = clip
			start = min(start, clip.StartUS)
			end = max(end, clip.EndUS)
		}
		err = tx.QueryRow(ctx, `INSERT INTO ke_archive_units(batch_id,producer_unit_id,recording_id,stream_id,timezone,local_hour,release_sha256,instrument,receipt_sha256,receipt_bytes,
  source_count,part_count,covered_count,input_bytes,media_bytes,proof_bytes,covered_raw_bytes,start_us,end_us)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19) RETURNING id`,
			rep.BatchID, u.UnitID, u.RecordingID, u.StreamID, u.Timezone, u.LocalHour, r.Release, vu.Instrument.ID, vu.Evidence.ReceiptSHA256, vu.Evidence.Receipt,
			c.Sources, c.Parts, c.Covered, u.InputBytes, c.MediaBytes, c.ProofBytes, c.CoveredRawBytes, start, end).Scan(&ru.ID)
		if err != nil {
			return err
		}
		type membership struct{ part, member int }
		memberships := map[int64]membership{}
		for j, part := range r.Parts {
			rp := &ru.Parts[j]
			m, p, rb := part.Object, part.Proof, vu.Instrument.RuleBound
			start, end := by[part.Members[0]].StartUS, by[part.Members[0]].EndUS
			for k, id := range part.Members {
				clip := by[id]
				start = min(start, clip.StartUS)
				end = max(end, clip.EndUS)
				memberships[id] = membership{j + 1, k + 1}
			}
			err = tx.QueryRow(ctx, `INSERT INTO ke_archive_parts(unit_id,ordinal,kind,bucket,object_key,size_bytes,sha256,etag,checksum_sha256,
    proof_key,proof_size_bytes,proof_sha256,proof_etag,proof_checksum_sha256,proof_bytes,release_sha256,instrument,per_join_upper_pct,
    skips_joined,skips,controls_joined,controls,verification,member_count,start_us,end_us)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18::text::numeric,$19,$20,$21,$22,$23,$24,$25,$26) RETURNING id`,
				ru.ID, j+1, Kind, Bucket, m.Key, m.SizeBytes, m.SHA256, m.ETag, m.ChecksumSHA256, p.Key, p.SizeBytes, p.SHA256, p.ETag, p.ChecksumSHA256, vu.ProofBytes[j],
				r.Release, vu.Instrument.ID, fmt.Sprintf("%.6f", rb.PerJoinUpperPct), rb.SkipsJoined, rb.Skips, rb.ControlsJoined, rb.Controls, part.Verify, len(part.Members), start, end).Scan(&rp.ID)
			if err != nil {
				return err
			}
		}
		for j, clip := range u.Clips {
			var po, mo *int
			if m, ok := memberships[clip.ClipID]; ok {
				po = &m.part
				mo = &m.member
			}
			_, err = tx.Exec(ctx, `INSERT INTO ke_archive_unit_sources(unit_id,ordinal,clip_id,part_ordinal,part_member_ordinal,bucket,object_key,size_bytes,sha256,etag,start_us,end_us,
   recording_job_id,capture_sequence,capture_attempt,lease_sha256,audio_present,nominal_s)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`,
				ru.ID, j+1, clip.ClipID, po, mo, Bucket, clip.ObjectKey, clip.SizeBytes, clip.SHA256, clip.ETag, clip.StartUS, clip.EndUS, clip.RecordingJobID, clip.CaptureSequence, clip.Attempt, clip.Lease, clip.AudioPresent, clip.NominalS)
			if err != nil {
				return err
			}
		}
	}
	return nil
}
