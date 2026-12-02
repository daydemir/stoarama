package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
)

type fakeRestorationReader struct {
	bucket string
	body   []byte
}

func (f fakeRestorationReader) Bucket() string { return f.bucket }
func (f fakeRestorationReader) Head(context.Context, string) (r2.ObjectHead, error) {
	if f.body == nil {
		return r2.ObjectHead{}, errors.New("not found")
	}
	return r2.ObjectHead{ETag: "etag-1", VersionID: "v1", SizeBytes: int64(len(f.body))}, nil
}
func (f fakeRestorationReader) OpenExact(context.Context, string, string, string) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(f.body)), nil
}

// A restoration is recorded only after the retired object's exact bytes were
// read back from R2, only with --apply, once, and never changed afterwards.
func TestR2RetirementRestorationRecord(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "r2_retirement_restoration")
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	body := []byte("a restored keep-20 stitched output")
	sum := sha256.Sum256(body)
	var id int64
	if err := pool.QueryRow(ctx, `INSERT INTO r2_object_retirements(kind,source_id,stream_id,bucket,object_key,size_bytes,sha256,reason,choice,manifest_sha256,policy_sha256)
 VALUES('collated',60707,12725,'stoarama','joined/goodplus-20260821-generation-1/objects/x.mp4',$1,$2,'r2prune_test','none',repeat('a',64),repeat('b',64)) RETURNING id`,
		len(body), hex.EncodeToString(sum[:])).Scan(&id); err != nil {
		t.Fatal(err)
	}
	recorded := func() (n int) {
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM r2_retirement_restorations`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	other := bytes.Clone(body)
	other[0] ^= 1
	for name, rd := range map[string]fakeRestorationReader{
		"absent":       {"stoarama", nil},
		"other bytes":  {"stoarama", other},
		"other size":   {"stoarama", append(bytes.Clone(body), 'x')},
		"other bucket": {"elsewhere", body},
	} {
		if _, err := recordR2RetirementRestoration(ctx, pool, rd, id, "op", "custody restore", true); err == nil || recorded() != 0 {
			t.Fatalf("%s: recorded (err=%v)", name, err)
		}
	}
	if _, err := recordR2RetirementRestoration(ctx, pool, fakeRestorationReader{"stoarama", body}, id+1, "op", "r", true); err == nil {
		t.Fatal("unknown retirement accepted")
	}
	good := fakeRestorationReader{"stoarama", body}
	if out, err := recordR2RetirementRestoration(ctx, pool, good, id, "op", "custody restore", false); err != nil || out.Recorded || out.ETag != "etag-1" || recorded() != 0 {
		t.Fatalf("dry run: %+v %v", out, err)
	}
	if out, err := recordR2RetirementRestoration(ctx, pool, good, id, "op", "custody restore", true); err != nil || !out.Recorded || recorded() != 1 {
		t.Fatalf("apply: %+v %v", out, err)
	}
	if _, err := recordR2RetirementRestoration(ctx, pool, good, id, "op", "again", true); err == nil {
		t.Fatal("second restoration of one retirement accepted")
	}
	for _, replica := range []bool{false, true} {
		for _, sql := range []string{`UPDATE r2_retirement_restorations SET reason='x'`, `DELETE FROM r2_retirement_restorations`, `TRUNCATE r2_retirement_restorations`} {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if replica {
				if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err != nil {
					t.Fatal(err)
				}
			}
			_, err = tx.Exec(ctx, sql)
			_ = tx.Rollback(ctx)
			if err == nil {
				t.Fatalf("%s accepted (replica=%t)", sql, replica)
			}
		}
	}
	if recorded() != 1 {
		t.Fatal("restoration lost")
	}
}
