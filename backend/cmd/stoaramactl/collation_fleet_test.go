package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/recordingnaming"
)

func fleetManifestFixture(t *testing.T) (collation.HourWork, collation.HourManifest, fleetReceipt) {
	t.Helper()
	start := time.Date(2026, 9, 1, 8, 0, 0, 0, time.UTC)
	id, _ := collation.HourIDFor("recovery-test", 7, "2026-09-01", 1)
	c := collation.Clip{ClipID: 1, RecordingID: 7, JobID: 9, Bucket: "stoarama", ObjectKey: "raw/exact.mp4", SizeBytes: 12,
		SHA256: strings.Repeat("a", 64), StartUTC: start, EndUTC: start.Add(time.Minute)}
	w := collation.HourWork{BatchID: "recovery-test", HourID: id, RecordingID: 7, Timezone: "UTC", LocalDate: "2026-09-01", DeliveryHour: 1,
		ScheduledStart: start, ScheduledEnd: start.Add(time.Hour), NamingProfile: string(recordingnaming.ProfileStoaramaV1), FolderName: "test", Clips: []collation.Clip{c}}
	rel, err := collation.DeliveryPath(w, c.StartUTC, c.EndUTC, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("b", 64)
	m := collation.HourManifest{SchemaVersion: 1, PolicyVersion: collation.PolicyVersion, Generation: collation.Generation, Status: collation.StatusCollated,
		BatchID: w.BatchID, HourID: id, RecordingID: 7, Timezone: w.Timezone, LocalDate: w.LocalDate, DeliveryHour: 1,
		ScheduledStart: w.ScheduledStart, ScheduledEnd: w.ScheduledEnd, SeamPolicy: collation.DefaultSeamPolicy(), MediaTool: "pinned",
		Clips: []collation.ClipDisposition{{Clip: c, Disposition: "included", Part: 1}},
		Outputs: []collation.Output{{Part: 1, Parts: 1, ObjectKey: collation.ObjectKey(w.BatchID, sha), NASRelativePath: rel, SizeBytes: 12, SHA256: sha,
			StartUTC: c.StartUTC, EndUTC: c.EndUTC, SourceClipIDs: []int64{1},
			Verification: collation.Verification{PayloadChainMatches: true, VideoTimingMatches: true, EdgeDecodeOK: true}}}}
	r := fleetReceipt{MediaTool: "pinned", FleetBuildResult: collation.FleetBuildResult{VerifiedClipIDs: []int64{1}}}
	return w, m, r
}
func TestFleetManifestRejectsChangedIdentityAndProof(t *testing.T) {
	w, m, r := fleetManifestFixture(t)
	if err := fleetManifest(w, m, r); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*collation.HourWork, *collation.HourManifest, *fleetReceipt)
	}{
		{"source hash", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) {
			m.Clips[0].Clip.SHA256 = strings.Repeat("f", 64)
		}},
		{"source omission", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) { m.Clips = nil }},
		{"receipt missing", func(_ *collation.HourWork, _ *collation.HourManifest, r *fleetReceipt) { r.VerifiedClipIDs = nil }},
		{"receipt foreign", func(_ *collation.HourWork, _ *collation.HourManifest, r *fleetReceipt) {
			r.VerifiedClipIDs = append(r.VerifiedClipIDs, 999)
		}},
		{"receipt duplicate", func(_ *collation.HourWork, _ *collation.HourManifest, r *fleetReceipt) {
			r.VerifiedClipIDs = []int64{1, 1}
		}},
		{"false remote timestamp", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) {
			m.Outputs[0].R2VerifiedAt = time.Now()
		}},
		{"wrong key", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) {
			m.Outputs[0].ObjectKey = "joined/other/objects/x.mp4"
		}},
		{"wrong path", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) {
			m.Outputs[0].NASRelativePath = "other.mp4"
		}},
		{"missing proof", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) {
			m.Outputs[0].Verification.PayloadChainMatches = false
		}},
		{"tool drift", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) { m.MediaTool = "different" }},
		{"token drift", func(_ *collation.HourWork, m *collation.HourManifest, _ *fleetReceipt) {
			m.Clips[0].Clip.CaptureLeaseOrdinal = 99
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, m, r := fleetManifestFixture(t)
			tc.change(&w, &m, &r)
			if err := fleetManifest(w, m, r); err == nil {
				t.Fatal("unsafe local manifest accepted")
			}
		})
	}
}

func TestFleetSourceComparisonEnrichesOnlyMissingCaptureFields(t *testing.T) {
	w, _, _ := fleetManifestFixture(t)
	planned := w.Clips[0]
	live := planned
	live.CaptureLeaseToken = "local-secret"
	live.CaptureSequence = 2
	if !sameFleetSource(planned, live) {
		t.Fatal("old pinned source cannot be enriched from live metadata")
	}
	planned.CaptureLeaseToken = "wrong"
	if sameFleetSource(planned, live) {
		t.Fatal("changed supplied capture token accepted")
	}
	planned = w.Clips[0]
	planned.SHA256 = strings.Repeat("c", 64)
	if sameFleetSource(planned, live) {
		t.Fatal("changed source digest accepted")
	}
}

func TestFleetOrdinalFlagsRemainReadOnly(t *testing.T) {
	ctx := context.Background()
	if err := fleetBuild(ctx, config.Config{}, []string{"--execute", "--lease-ordinals"}); err == nil || err.Error() != "fleet lease ordinal execution not yet approved" {
		t.Fatalf("combined execute/ordinal flags were not refused before credential or DB use: %v", err)
	}
	if err := fleetPublish(ctx, config.Config{}, []string{"--apply", "--lease-ordinals"}); err == nil || err.Error() != "fleet lease ordinal publication not yet approved" {
		t.Fatalf("combined apply/ordinal flags were not refused before credential or DB use: %v", err)
	}
}

func TestFleetToolchainClosurePin(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	lib := filepath.Join(root, "libfixture.dylib")
	if err := os.WriteFile(lib, []byte("pinned library"), 0600); err != nil {
		t.Fatal(err)
	}
	var tools collation.Tools
	var hashes, closure []string
	for _, name := range []string{"ffmpeg", "ffprobe"} {
		p := filepath.Join(root, name)
		// A synthetic tool trace models dyld without using any installed media
		// tool or the network. The deliberately minimal child environment is
		// checked as well.
		script := fmt.Sprintf("#!/bin/sh\n[ -z \"$R2_SECRET_ACCESS_KEY\" ] || exit 9\nprintf 'dyld[1]: <uuid> %%s\\n' \"$0\" '%s' /System/foo /usr/lib/foo >&2\nprintf '%s version 9.0.1 fixture\\n'\n", lib, name)
		if err := os.WriteFile(p, []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		sha := fleetDigest([]byte(script))
		hashes = append(hashes, sha)
		closure = append(closure, name+" "+name+" "+sha, name+" libfixture.dylib "+fleetDigest([]byte("pinned library")))
		if name == "ffmpeg" {
			tools.FFmpeg = p
		} else {
			tools.FFprobe = p
		}
	}
	t.Setenv("R2_SECRET_ACCESS_KEY", "synthetic-must-not-inherit")
	want := fleetDigest([]byte(strings.Join(closure, "\n") + "\n"))
	if _, err := fleetToolVersion(context.Background(), tools, hashes[0], hashes[1], want, root); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lib, []byte("changed library"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := fleetToolVersion(context.Background(), tools, hashes[0], hashes[1], want, root); err == nil {
		t.Fatal("mismatched library accepted despite correct executable pin")
	}
	outside := filepath.Join(filepath.Dir(root), "outside.dylib")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(outside)
	trace := fmt.Sprintf("dyld[1]: <uuid> %s\ndyld[1]: <uuid> %s", tools.FFmpeg, outside)
	if _, err := fleetMediaImages(trace, tools.FFmpeg, root); err == nil {
		t.Fatal("outside dynamic library accepted")
	}
	if _, err := fleetMediaImages("", tools.FFmpeg, root); err == nil {
		t.Fatal("missing image trace accepted")
	}
}

func TestFleetWorkerSterileEnv(t *testing.T) {
	env := []string{"HOME=/Users/sunny", "PATH=/usr/bin:/bin:/opt/homebrew/bin", "GOTRACEBACK=none", "DYLD_LIBRARY_PATH=/private/pinned/lib"}
	if !fleetWorkerEnvAllowed(env) {
		t.Fatal("exact sterile launcher environment refused")
	}
	for _, extra := range []string{"FUTURE_AUTH_NAME=synthetic", "FUTURE_AUTH_NAME=", "HOME=/other", "invalid"} {
		if fleetWorkerEnvAllowed(append(append([]string(nil), env...), extra)) {
			t.Fatal("non-sterile worker environment accepted")
		}
	}
	if fleetWorkerEnvAllowed(env[:3]) {
		t.Fatal("incomplete sterile environment accepted")
	}
}
