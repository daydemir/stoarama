package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
)

func TestNASKEExactScopeRefusesOtherRoster(t *testing.T) {
	raw := []byte(nasKEExactScopeHeader + "\n1\t1\t1\t2026-10-10\t100\t" + nasKEExactScopeSHA + "\ta/b.mp4\n")
	for _, digest := range []string{"", nasKEExactScopeSHA, nasKESurvivorSHA(raw)} {
		if _, err := parseNASKEExactScope(raw, digest); err == nil {
			t.Fatal("unapproved scope accepted")
		}
	}
}

func TestNASKEExactScopeKeepRequiresBothExactReasons(t *testing.T) {
	rows := []nasKESurvivorRow{{Key: "joined/a"}, {Key: "joined/b"}}
	for _, test := range []struct {
		text string
		ok   bool
	}{
		{"joined/a\tke_stitched,k_roster\njoined/b\tk_roster,ke_stitched\n", true},
		{"joined/a\tke_stitched,k_roster\njoined/b\tke_stitched\n", false},
		{"joined/a\tke_stitched,k_roster\njoined/b\tk_roster\n", false},
		{"joined/a\tke_stitched,k_roster\njoined/ba\tke_stitched,k_roster\n", false},
		{"joined/a\tke_stitched,k_roster\njoined/a\tke_stitched,k_roster\njoined/b\tke_stitched,k_roster\n", false},
	} {
		var raw bytes.Buffer
		z := gzip.NewWriter(&raw)
		if _, err := z.Write([]byte(test.text)); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := nasKEExactScopeKeep(raw.Bytes(), rows); (err == nil) != test.ok {
			t.Fatalf("keep=%q: %v, want ok=%t", test.text, err, test.ok)
		}
	}
}

func TestNASKEExactScopePreviewBindsExactReviewedFile(t *testing.T) {
	report := api.NASKEExactScopeReport{}
	for i := 0; i < nasKEExactScopeDays; i++ {
		clips := int64(1)
		bytes := int64(1)
		if i == 0 {
			clips = nasKEExactScopeClips - nasKEExactScopeDays + 1
			bytes = nasKEExactScopeBytes - nasKEExactScopeDays + 1
			report.EligibleDays, report.EligibleClips, report.EligibleBytes = 1, clips, bytes
		}
		d := api.NASKEExactScopeDay{StreamID: 78, Dir: fmt.Sprintf("fixture/%d", i), Date: "2026-10-10", Clips: clips, Bytes: bytes}
		if i != 0 {
			d.Refusal = "held"
		}
		report.Days = append(report.Days, d)
	}
	keep := []byte("pinned K")
	p := nasKEExactScopePreview{Phase: nasKEExactScopePreviewPhase, RosterSHA: nasKEExactScopeSHA,
		KeepSHA: nasKESurvivorSHA(keep), CoverSHA: nasKEExactScopeSHA, CoverKeys: nasKEExactScopeKeys,
		CohortSHA: nasKEExactScopeCohortSHA, LiveProof: nasKEExactScopeProofSHA,
		Authority:  nasKEExactScopeAuthority{Schema: "0320_nas_ke_raw_survivor.sql", SurvivorSHA: nasKEExactScopeSurvivorSHA, EndpointSHA: nasKEExactScopeSHA},
		ObservedAt: time.Now(), Report: report}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	digest := nasKESurvivorSHA(raw)
	if _, err := readNASKEExactScopePreview(raw, digest, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := readNASKEExactScopePreview(raw, digest, []byte("changed K")); err == nil {
		t.Fatal("changed K accepted")
	}
	if _, err := readNASKEExactScopePreview(append(raw, '\n'), digest, keep); err == nil {
		t.Fatal("changed proof bytes accepted")
	}
	p.Report.EligibleBytes++
	changed, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readNASKEExactScopePreview(changed, nasKESurvivorSHA(changed), keep); err == nil {
		t.Fatal("invalid accounting accepted")
	}
	p.Report.EligibleBytes--
	p.Phase = "KE_SOURCE_SCOPE_LOADED"
	changed, err = json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readNASKEExactScopePreview(changed, nasKESurvivorSHA(changed), keep); err == nil {
		t.Fatal("non-preview accepted")
	}
}

func TestNASKEExactScopeCoverDigestBindsEveryIdentity(t *testing.T) {
	one := nasKESurvivorRow{Key: "joined/a", Size: 100, SHA256: nasKEExactScopeSHA, ETag: "abcdef"}
	prior, err := nasKEExactScopeCoverSHA([]nasKESurvivorRow{one})
	if err != nil {
		t.Fatal(err)
	}
	for _, changed := range []nasKESurvivorRow{
		{Key: "joined/b", Size: one.Size, SHA256: one.SHA256, ETag: one.ETag},
		{Key: one.Key, Size: one.Size + 1, SHA256: one.SHA256, ETag: one.ETag},
		{Key: one.Key, Size: one.Size, SHA256: nasKEExactScopeCohortSHA, ETag: one.ETag},
		{Key: one.Key, Size: one.Size, SHA256: one.SHA256, ETag: "different"},
	} {
		digest, err := nasKEExactScopeCoverSHA([]nasKESurvivorRow{changed})
		if err != nil || digest == prior {
			t.Fatalf("cover digest failed to bind identity: %v", err)
		}
	}
}

// Run the new authority query and short apply transaction against the real
// migrated disposable schema, not a mock of the authority SQL. Only the
// immutable production-roster trigger is disabled in this fixture: the
// production digest cannot describe synthetic clips. Its refusal and all
// the live scoped-day checks are exercised by the API regression separately.
func TestNASKEExactScopeApplyRechecksPinnedAuthority(t *testing.T) {
	pool := dayReleaseFixture(t)
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := api.ActivateNASDeliveryFence(ctx, tx); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`SELECT activate_nas_media_keep20('bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393','')`)
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)`, nasKEExactScopeSHA)
	exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(4) ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers)
 VALUES($1,13424,91517,91517)`, nasKEExactScopeSurvivorSHA)
	exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 SELECT (SELECT max(id) FROM nas_cleanup_ke_survivor_loads),n,'joined/fixture/'||n||'.mp4',100,repeat('a',64),repeat('b',32),4,'ke-cover'
 FROM generate_series(1,$1::integer) n`, nasKEExactScopeKeys)

	var row nasKEExactScopeRow
	if err := pool.QueryRow(ctx, `SELECT c.id,c.recording_id,r.stream_id,c.size_bytes,
 (c.clip_start_at AT TIME ZONE 'Asia/Seoul')::date,lower(c.sha256),c.display_path
 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id WHERE c.id=4`).Scan(
		&row.clip, &row.recording, &row.stream, &row.size, &row.date, &row.sha, &row.relative); err != nil {
		t.Fatal(err)
	}
	rows := []nasKEExactScopeRow{row}
	var raw bytes.Buffer
	gz := gzip.NewWriter(&raw)
	for i := 1; i <= nasKEExactScopeKeys; i++ {
		if _, err := fmt.Fprintf(gz, "joined/fixture/%d.mp4\tke_stitched,k_roster\n", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	keep := raw.Bytes()
	// This is the actual authority snapshot SQL, including the fence,
	// served ledger, GSS completion and effective window hash.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	authority, authErr := readNASKEExactScopeAuthority(ctx, tx)
	_ = tx.Rollback(ctx)
	if authErr != nil || authority.Schema == "" || authority.SurvivorSHA != nasKEExactScopeSurvivorSHA || authority.EndpointSHA != nasKEExactScopeSHA {
		t.Fatalf("authority: %+v, %v", authority, authErr)
	}
	exec(`ALTER TABLE nas_cleanup_ke_source_scope DISABLE TRIGGER nas_cleanup_ke_source_scope_insert`)
	defer exec(`ALTER TABLE nas_cleanup_ke_source_scope ENABLE ALWAYS TRIGGER nas_cleanup_ke_source_scope_insert`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = insertNASKEExactScope(ctx, tx, rows); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	covers, digest, coverErr := nasKEExactScopeCovers(ctx, tx, keep)
	_ = tx.Rollback(ctx)
	if coverErr != nil || len(covers) != nasKEExactScopeKeys || !nasKELowerHex(digest, 32) {
		t.Fatalf("cover: %d, %v", len(covers), coverErr)
	}
	p := nasKEExactScopePreview{Authority: authority, CoverSHA: digest}
	refuse := func(proof nasKEExactScopePreview, want string) {
		t.Helper()
		if err := applyNASKEExactScope(ctx, pool, rows, keep, proof); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %q refusal, got %v", want, err)
		}
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_source_scope`).Scan(&n); err != nil || n != 0 {
			t.Fatalf("refusal published scope: %d %v", n, err)
		}
	}
	changed := p
	changed.Authority.Best14Load++
	refuse(changed, "authority changed")
	exec(`UPDATE nas_cleanup_maintenance SET active=true WHERE singleton`)
	refuse(p, "maintenance")
	exec(`UPDATE nas_cleanup_maintenance SET active=false WHERE singleton`)
	exec(`INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode,approval_reason,approved_until)
 VALUES(47,13,'preview-active','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',repeat('d',64),1,1,100,'enabled','fixture',now()+interval '1 hour')`)
	refuse(p, "quiet reconciled")
	exec(`UPDATE nas_cleanup_day_plans SET mode='paused' WHERE label='preview-active'`)
	changed = p
	changed.CoverSHA = nasKEExactScopeSHA
	refuse(changed, "cover identities changed")
	if err := applyNASKEExactScope(ctx, pool, rows, keep, p); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_source_scope`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("exact fixture commit: %d %v", n, err)
	}
}
