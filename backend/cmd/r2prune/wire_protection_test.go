package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestProviderDeleteRequiresLiveFenceBeforeAnyWire(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); t.Error("wire escaped live refusal") }))
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "test")
	t.Setenv("R2_SECRET_ACCESS_KEY", "test")
	t.Setenv("R2_BUCKET", "stoarama")
	t.Setenv("PGHOST", "")
	st, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	st.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	keys := []string{"managed/ke/approved-raw.mp4", "managed/other.mp4"}
	// Old reviewed artifacts do not provide live admission.
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || !strings.Contains(err.Error(), "PG environment") {
		t.Fatalf("missing DB accepted: %v", err)
	}
	st.wireGuard = nil
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil {
		t.Fatal("missing wire guard accepted")
	}
	checked := false
	st.wireGuard = func(_ context.Context, bucket string, got []string, _ func(context.Context) error) error {
		checked = bucket == "stoarama" && len(got) == 2 && got[0] == keys[0] && got[1] == keys[1]
		return errors.New("live exact survivor protected")
	}
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || !checked || calls.Load() != 0 {
		t.Fatal("live batch refusal was not atomic", err)
	}
}

func TestPermanentSurvivorExportIgnoresPolicy(t *testing.T) {
	f := writeFile(t, t.TempDir(), "protect.tsv", "r2_survivor_key\tmanaged/ke/approved-raw.mp4\n")
	src, err := newInputSet().file(f)
	if err != nil {
		t.Fatal(err)
	}
	r := &rules{Keys: map[string]keyRule{}, KE: map[int64]bool{}}
	if err = r.loadDBProtect(src); err != nil {
		t.Fatal(err)
	}
	k, ok := r.Keys["managed/ke/approved-raw.mp4"]
	if !ok || k.WindowOnly || k.Class != protectKeepEverything {
		t.Fatalf("permanent hold missing: %+v", k)
	}
}
