package main

import (
	"os"
	"strconv"
	"strings"
	"testing"
)

// unlockedFixture is a candidate held by an R2 same-bytes survivor that sits
// under no bucket-lock prefix, with K naming that copy from the given source.
// The run carries the exact unlocked acknowledgement and no --lock-readback.
func unlockedFixture(t *testing.T, source string) (*admissionFixture, string) {
	t.Helper()
	a := newAdmissionFixture(t)
	same := "joined/recovery/objects/same-copy.mp4"
	// A same-bytes survivor is only proven by a single-part MD5 ETag on both
	// the candidate and the kept copy.
	a.etags[a.cand] = md5ETagA
	a.setKeep(t,
		keepObject{Key: same, Size: 100, SHA256: shaOf(a.cand), ETag: md5ETagA, Source: source},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
	writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
		Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
	// The candidate's own receipt must describe the ETag the listing carries.
	writeJSONL(t, a.files.candidateReceipts,
		candidateReceipt{Key: a.cand, Size: 100, ETag: md5ETagA, SHA256: shaOf(a.cand), Source: "full_body"},
		candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, SHA256: shaOf(a.ke), Source: "catalog"})
	a.files.lockReadback, a.files.lockBucket = "", ""
	a.files.unlockedAck = unlockedSurvivorsAck
	return a, same
}

// unlockedStore is the fake holding the candidate, its kept copy and the KE key.
func unlockedStore(a *admissionFixture, same string) *fakeStore {
	return newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, md5ETagA}, same: {100, md5ETagA}, a.ke: {106, keETag}})
}

// TestUnlockedAckAdmitsProtectedSources proves the pinned unlocked mode admits
// and deletes an R2 survivor with no bucket lock only for the three sources that
// name a protected primary, and records the acknowledgement in the ledger.
func TestUnlockedAckAdmitsProtectedSources(t *testing.T) {
	for _, source := range []string{keepSourceServed, keepSourceRollback, keepSourceKECover} {
		t.Run(source, func(t *testing.T) {
			a, same := unlockedFixture(t, source)
			fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, same: 100, a.ke: 106})
			if sum.Delete.Objects != 1 {
				t.Fatalf("an unlocked survivor from %q must be admitted: %+v %+v", source, sum.Delete, sum.ByClass)
			}
			if sum.UnlockedSurvivorsAck != unlockedSurvivorsAck {
				t.Fatalf("the plan must pin the acknowledgement, got %q", sum.UnlockedSurvivorsAck)
			}
			fake := unlockedStore(a, same)
			ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
			if err != nil {
				t.Fatalf("delete: %v", err)
			}
			if fake.deleteCount() != 1 {
				t.Fatalf("want one DeleteObjects, got %d", fake.deleteCount())
			}
			if fake.keeps(a.cand) {
				t.Fatal("the admitted candidate must be deleted")
			}
			header, rows := ledgerRows(t, ledger)
			if header.UnlockedSurvivorsAck != unlockedSurvivorsAck {
				t.Fatalf("the ledger header must record the acknowledgement, got %q", header.UnlockedSurvivorsAck)
			}
			if len(rows) != 1 || rows[0].Outcome != outcomeDeleted || rows[0].Key != a.cand {
				t.Fatalf("want one deleted row, got %+v", rows)
			}
		})
	}
}

// TestUnlockedAckRefusesOtherSources protects a K survivor whose source names no
// protected primary: ke-sole-copy is the copy itself, so the acknowledgement
// cannot stand in for a lock.
func TestUnlockedAckRefusesOtherSources(t *testing.T) {
	a, same := unlockedFixture(t, "ke-sole-copy")
	_, _, _, sum := a.plan(t, map[string]int64{a.cand: 100, same: 100, a.ke: 106})
	if sum.ByClass[protectSurvivorUnlocked] == nil || sum.Delete.Objects != 0 {
		t.Fatalf("an unlocked ke-sole-copy survivor must be protected as survivor_unlocked: %+v %+v", sum.Delete, sum.ByClass)
	}
	// The boundary refuses a hand-built row for the same reason.
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.files.load()
	if err != nil {
		t.Fatal(err)
	}
	o := object{Key: a.cand, Size: 100, ETag: md5ETagA, MTime: w0}
	r.Fresh = map[string]object{a.cand: o}
	proof := adm.survivors[a.cand].Survivor
	row := manifestRow{Key: a.cand, Size: 100, ETag: md5ETagA, MTime: w0, Class: deleteRawOutsideWindow,
		SHA256: shaOf(a.cand), Survivor: &proof}
	fake := unlockedStore(a, same)
	if err := deleteBatchOnce(t.Context(), fake, r, adm, []manifestRow{row},
		func([]ledgerRow) error { return nil }); err == nil {
		t.Fatal("the boundary must refuse an unlocked survivor from another source")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("a refused batch sent %d DeleteObjects", fake.deleteCount())
	}
}

// TestUnlockedAckMustBeTheConstant refuses any other non-empty value at load,
// at plan and at delete, before any wire call.
func TestUnlockedAckMustBeTheConstant(t *testing.T) {
	a, same := unlockedFixture(t, keepSourceServed)
	for _, wrong := range []string{"yes", unlockedSurvivorsAck + "x", strings.ToUpper(unlockedSurvivorsAck)} {
		a.files.unlockedAck = wrong
		if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
			!strings.Contains(err.Error(), "not the accepted acknowledgement") {
			t.Fatalf("ack %q must refuse, got %v", wrong, err)
		}
	}
	a.files.unlockedAck = unlockedSurvivorsAck
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, same: 100, a.ke: 106})
	if sum.Delete.Objects != 1 {
		t.Fatalf("the reviewed plan must admit under the constant: %+v", sum.Delete)
	}
	a.files.unlockedAck = "k-deleter-primary-guard"
	fake := unlockedStore(a, same)
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err == nil ||
		!strings.Contains(err.Error(), "not the accepted acknowledgement") {
		t.Fatalf("a wrong acknowledgement must refuse the delete run, got %v", err)
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a refused run sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
}

// TestUnlockedAckMustMatchThePlan refuses when the acknowledgement is present at
// plan but absent at delete, and the other way round: the two are different
// proofs of the same manifest.
func TestUnlockedAckMustMatchThePlan(t *testing.T) {
	t.Run("plan ack, delete without", func(t *testing.T) {
		a, same := unlockedFixture(t, keepSourceServed)
		fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, same: 100, a.ke: 106})
		a.files.unlockedAck = ""
		fake := unlockedStore(a, same)
		if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err == nil ||
			!strings.Contains(err.Error(), "is not the plan's") {
			t.Fatalf("a delete without the plan's acknowledgement must refuse, got %v", err)
		}
		if fake.deleteCount() != 0 || len(fake.heads) != 0 {
			t.Fatalf("a refused run sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
		}
	})
	t.Run("delete ack, plan without", func(t *testing.T) {
		a := newAdmissionFixture(t)
		fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
		a.files.unlockedAck = unlockedSurvivorsAck
		fake := newFakeStore("stoarama", map[string]fakeObject{
			a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
		if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err == nil ||
			!strings.Contains(err.Error(), "is not the plan's") {
			t.Fatalf("a delete adding an acknowledgement the plan lacks must refuse, got %v", err)
		}
		if fake.deleteCount() != 0 || len(fake.heads) != 0 {
			t.Fatalf("a refused run sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
		}
	})
}

// TestNoAckAndNoLockStillRefuses keeps today's behaviour: without the
// acknowledgement a bucket-lock read-back is mandatory, so an unlocked survivor
// is protected exactly as before.
func TestNoAckAndNoLockStillRefuses(t *testing.T) {
	a, _ := unlockedFixture(t, keepSourceServed)
	a.files.unlockedAck = ""
	// Required: a run with neither a lock nor the acknowledgement never loads.
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "--lock-readback") {
		t.Fatalf("a run with no lock and no acknowledgement must refuse, got %v", err)
	}
	// Plan refuses for the same reason, before writing its output directory.
	dir := t.TempDir()
	snapshot := writeFile(t, dir, "snapshot.tsv", a.cand+"\t100\t"+md5ETagA+"\t"+strconv.FormatInt(w0, 10)+"\n")
	out := dir + "/plan"
	if err := runPlan(append([]string{"--snapshot", snapshot, "--out", out}, a.ruleFlags()...)); err == nil {
		t.Fatal("plan must refuse without a lock read-back")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("a refused plan wrote an output directory: %v", err)
	}
	// The same files plan once the acknowledgement is restored: the lock
	// requirement, not the survivor, was the blocker.
	a.files.unlockedAck = unlockedSurvivorsAck
	if _, _, _, sum := a.plan(t, map[string]int64{a.cand: 100, "joined/recovery/objects/same-copy.mp4": 100, a.ke: 106}); sum.Delete.Objects != 1 {
		t.Fatalf("the same candidate must admit with the acknowledgement: %+v", sum.Delete)
	}
}
