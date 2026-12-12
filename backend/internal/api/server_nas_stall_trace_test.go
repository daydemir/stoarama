package api

// The stall-trace release is the serve-check release with client-side step
// tracing only. These tests pin the exact label pair: every admission predicate
// that admitted serve-check must admit stall-trace identically, unknown labels
// must stay refused, and the real migration chain must bind the new label to
// the same storage sample, lease capacity, day receipt and physical check.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStallTraceVersionIsServeCheckPlusTracing(t *testing.T) {
	if nasStallTraceClientVersion != "r2-copy-v8-stall-trace" {
		t.Fatalf("new immutable label moved: %q", nasStallTraceClientVersion)
	}
	for _, version := range []string{nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion} {
		if !nasServeCheckVersion(version) {
			t.Fatalf("%q lost the serve-check pair", version)
		}
		for name, ok := range map[string]bool{
			"day accounted":     nasDayAccountedVersion(version),
			"fast copy line":    nasFastCopyLine(version),
			"r2 fast copy line": nasR2FastCopyLine(version),
			"copy supports":     nasCopySupportsVersion(version),
			"raw copy only":     nasLowMemoryRawCopyOnly(version),
			"storage budget":    nasStorageBudgetVersion(version) == version,
			"cleanup bulk":      nasCleanupSupportsBulk(version),
			"cleanup execution": nasCleanupSupportsExecution(version),
			"recovery evidence": nasCleanupRecoveryNameSizeLine(version),
		} {
			if !ok {
				t.Fatalf("%q lost %s", version, name)
			}
		}
		for name, list := range map[string][]string{
			"served copy":   nasServedCopyVersions,
			"swap day":      nasSwapDayVersions,
			"day inventory": nasDayInventoryVersions,
			"day mode":      nasCleanupDayModeVersions,
			"day KE":        nasCleanupDayKEVersions,
			"fast copy":     nasFastCopyVersions,
			"day":           nasCleanupDayVersions,
		} {
			if !stallTraceContains(list, version) {
				t.Fatalf("%q missing from %s", version, name)
			}
		}
		if !nasDayVerifiesLiveWindow[version] {
			t.Fatalf("%q lost live-window verification", version)
		}
		if !nasDeliveryCopyVersion(version) {
			t.Fatalf("%q lost delivery-copy eligibility", version)
		}
		if !stallTraceHasKind(nasR2DeliveryLeaseKinds(version), NASR2CopyServed) {
			t.Fatalf("%q lost served lease kinds", version)
		}
	}
	// A neighbour or a suffix never guesses admission.
	for _, unknown := range []string{
		nasStallTraceClientVersion + "-extra", strings.TrimSuffix(nasStallTraceClientVersion, "-stall-trace"),
		"r2-copy-v8-stall", "r2-copy-v8-stall-trace2", "",
	} {
		if nasServeCheckVersion(unknown) {
			t.Fatalf("unknown label %q admitted as serve-check", unknown)
		}
		if nasDayAccountedVersion(unknown) || nasFastCopyLine(unknown) || nasR2FastCopyLine(unknown) ||
			nasCopySupportsVersion(unknown) || nasStorageBudgetVersion(unknown) != "" || nasCleanupSupportsBulk(unknown) {
			t.Fatalf("unknown label %q earned admission", unknown)
		}
	}
	// The older neighbour keeps its own, narrower behaviour.
	if nasServeCheckVersion(nasDayAccountedClientVersion) {
		t.Fatal("day-accounted must not join the serve-check pair")
	}
}

func stallTraceContains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

func stallTraceHasKind(list []NASR2CopyKind, want NASR2CopyKind) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// The real migration chain must bind the new label to the same storage sample,
// 64-lease capacity, exact day receipt, partial-recovery readiness and physical
// check as serve-check, and the two labels must never cross pair.
func TestStallTraceMigrationBindsExactServeCheckProtocol(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	dayGSSRoster(t, exec, 1)

	// Storage binding accepts both exact labels and refuses an unreviewed one.
	for _, version := range []string{nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion} {
		exec(`UPDATE connections SET client_version=$1,nas_storage_client_version=$1,nas_storage_budget_at=now(),
 nas_storage_free_bytes=3000000000000,nas_storage_total_bytes=7000000000000,nas_storage_reported_at=now(),last_seen_at=now() WHERE id=13`, version)
	}
	var tag string
	if err := pool.QueryRow(ctx, `SELECT nas_storage_client_version FROM connections WHERE id=13`).Scan(&tag); err != nil || tag != nasDirtyIndexClientVersion {
		t.Fatalf("storage binding did not persist dirty-index: %q %v", tag, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE connections SET nas_storage_client_version='r2-copy-v8-stall-trace-x' WHERE id=13`); err == nil {
		t.Fatal("storage binding accepted an unreviewed literal")
	}
	// Unknown copy labels are still refused by the reviewed-release gate.
	if got := nasRequestWorkVersionStallTrace(t, "stoarama-nas-pull/"+nasStallTraceClientVersion); got != nasStallTraceClientVersion {
		t.Fatalf("copy admission: %q", got)
	}
	if got := nasRequestWorkVersionStallTrace(t, "stoarama-nas-pull/r2-copy-v8-stall-trace-x"); got != "" {
		t.Fatalf("copy admission accepted an unknown label: %q", got)
	}

	// The exact day receipt accepts both labels and refuses neighbours.
	entries := `[{"name":"a.mp4","size_bytes":10,"sidecar":false}]`
	receipt := func(version string) string {
		return `{"client_version":"` + version + `","outcome":"deleted","refusal":"","media_files":1,"media_bytes":10,
 "sidecar_files":0,"sidecar_bytes":0,"remaining_files":0,"removed":[{"name":"a.mp4","size_bytes":10,"sidecar":false}],"remaining":[]}`
	}
	valid := func(body string) bool {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_exact_receipt_valid($1::jsonb,$2::jsonb,false)`, entries, body).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	for _, version := range []string{nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion} {
		if !valid(receipt(version)) {
			t.Fatalf("exact receipt refused %q", version)
		}
	}
	for _, version := range []string{nasReceiptRecoveryClientVersion, "r2-copy-v8-stall-trace-x", ""} {
		if valid(receipt(version)) {
			t.Fatalf("exact receipt accepted %q", version)
		}
	}

	// Partial-recovery readiness: same label on both fields, either exact value.
	for _, tc := range []struct {
		client, storage string
		want            bool
	}{
		{nasServeCheckClientVersion, nasServeCheckClientVersion, true},
		{nasStallTraceClientVersion, nasStallTraceClientVersion, true},
		{nasDirtyIndexClientVersion, nasDirtyIndexClientVersion, true},
		{nasDirtyIndexClientVersion, nasStallTraceClientVersion, false},
		{nasStallTraceClientVersion, nasServeCheckClientVersion, false},
		{nasServeCheckClientVersion, nasStallTraceClientVersion, false},
		{nasStallTraceClientVersion, nasReceiptRecoveryClientVersion, false},
	} {
		exec(`UPDATE nas_cleanup_maintenance SET active=false`)
		exec(`UPDATE connections SET client_version=$1,nas_storage_client_version=$2,nas_storage_budget_at=now(),
 nas_storage_free_bytes=3000000000000,last_seen_at=now() WHERE id=13`, tc.client, tc.storage)
		var ready bool
		if err := pool.QueryRow(ctx, `SELECT nas_r2_copy_partial_recovery_ready('{}'::bigint[])`).Scan(&ready); err != nil {
			t.Fatal(err)
		}
		if ready != tc.want {
			t.Fatalf("partial recovery readiness(%q,%q)=%v", tc.client, tc.storage, ready)
		}
	}

	// The physical-check evidence constraint takes both labels, nothing else.
	exec(`INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
 SELECT repeat('c',64),generation,repeat('d',64),'[]'::jsonb,1,10 FROM gss_public_generation_pin`)
	for i, version := range []string{nasServeCheckClientVersion, nasStallTraceClientVersion} {
		if _, err := pool.Exec(ctx, `INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('c',64),now()+$1*interval '1 second',$2)`, i+1, version); err != nil {
			t.Fatalf("physical check refused %q: %v", version, err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('c',64),now()+interval '10 seconds','r2-copy-v8-stall-trace-x')`); err == nil {
		t.Fatal("physical check accepted an unknown label")
	}

	// The new label takes the 64-lease class.
	exec(`UPDATE connections SET client_version=$1 WHERE id=13`, nasStallTraceClientVersion)
	// The keep-20 copy trigger requires the item to lie in the active window.
	lease := `INSERT INTO nas_r2_copy_items(id,connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state,lease_token,lease_expires_at)
 OVERRIDING SYSTEM VALUE VALUES($1::bigint,13,'raw',$1::bigint,repeat('a',64),repeat('b',64),
 jsonb_build_object('stream_id',3,'start_at','2026-09-20T00:00:00Z','end_at','2026-09-20T00:01:00Z'),
 'leased',md5($1::text),now()+interval '1 hour')`
	for id := int64(70001); id < 70065; id++ {
		exec(lease, id)
	}
	var live int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_r2_copy_items WHERE state='leased'`).Scan(&live); err != nil || live != 64 {
		t.Fatalf("64-lease class admitted %d: %v", live, err)
	}
	if _, err := pool.Exec(ctx, lease, int64(70065)); err == nil {
		t.Fatal("fast class admitted a 65th live lease")
	}
}

// nasRequestWorkVersionStallTrace runs the real reviewed-release predicate for
// the copy purpose and returns the admitted version ("" when refused).
func nasRequestWorkVersionStallTrace(t *testing.T, userAgent string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/account/connections/r2-copy/lease", nil)
	req.Header.Set("User-Agent", userAgent)
	version, ok := nasRequestWorkVersion(req, nasConnectionCopy)
	if !ok {
		return ""
	}
	return version
}
