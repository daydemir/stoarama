package main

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
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
)

const fleetPeer = "sunny@sunnys-mac-mini"

var fleetSafePath = regexp.MustCompile(`^/[A-Za-z0-9_./-]+$`)

type fleetInput struct {
	worklist, workSHA, ledger, ledgerSHA *string
	ordinals                             *bool
}

func fleetInputFlags(fs *flag.FlagSet) fleetInput {
	return fleetInput{
		fs.String("worklist", "", "one exact local hour worklist"),
		fs.String("worklist-sha256", "", "reviewed worklist digest"),
		fs.String("repair-ledger", "", "authoritative repair ledger"),
		fs.String("repair-ledger-sha256", "", "reviewed ledger digest"),
		fs.Bool("lease-ordinals", false, "compare hour-local capture lease ordinals; dry-run only until reviewed"),
	}
}

type fleetReceipt struct {
	HourID        string `json:"hour_id"`
	WorklistSHA   string `json:"worklist_sha256"`
	LedgerSHA     string `json:"ledger_sha256"`
	LeaseWorkSHA  string `json:"lease_work_sha256"`
	BinarySHA     string `json:"binary_sha256"`
	FFmpegSHA     string `json:"ffmpeg_sha256"`
	FFprobeSHA    string `json:"ffprobe_sha256"`
	ClosureSHA    string `json:"toolchain_closure_sha256"`
	MediaTool     string `json:"media_tool"`
	RemoteRoot    string `json:"remote_root"`
	LeaseOrdinals bool   `json:"lease_ordinals"`
	collation.FleetBuildResult
}

func fleetDigest(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func fleetReadPinned(p, want string, limit int64) ([]byte, error) {
	if !collationSHA256.MatchString(want) {
		return nil, errors.New("fleet digest pin required")
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, errors.New("fleet pinned file unavailable")
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > limit {
		return nil, errors.New("fleet pinned file refused")
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(b)) > limit || fleetDigest(b) != want {
		return nil, errors.New("fleet pinned file identity differs")
	}
	return b, nil
}
func fleetFileHash(p string) (int64, string, error) {
	f, err := os.Open(p)
	if err != nil {
		return 0, "", errors.New("fleet file unavailable")
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		return 0, "", errors.New("fleet file refused")
	}
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil || n != st.Size() {
		return 0, "", errors.New("fleet file read failed")
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}
func fleetHashMatches(p, want string) bool {
	_, got, err := fleetFileHash(p)
	return collationSHA256.MatchString(want) && err == nil && got == want
}

func fleetPathOK(p string) bool {
	return filepath.IsAbs(p) && filepath.Clean(p) == p && fleetSafePath.MatchString(p) && !strings.Contains(p, "..")
}
func fleetWorkHash(w collation.HourWork) (string, error) {
	b, err := json.Marshal(w)
	if err != nil {
		return "", errors.New("fleet work encoding refused")
	}
	return fleetDigest(b), nil
}
func fleetControllerPool(ctx context.Context, cfg config.Config, readOnly bool) (*pgxpool.Pool, error) {
	// The credential-side shim supplies PG* only, never DATABASE_URL.
	if cfg.DatabaseURL != "" || os.Getenv("PGHOST") == "" || os.Getenv("PGUSER") == "" || os.Getenv("PGPASSWORD") == "" || os.Getenv("PGDATABASE") != "stoarama" {
		return nil, errors.New("fleet PG-only controller configuration refused")
	}
	pc, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, errors.New("fleet PG-only controller configuration refused")
	}
	pc.MaxConns = 4
	pc.ConnConfig.RuntimeParams["application_name"] = "stoarama-keep20-fleet"
	pc.ConnConfig.RuntimeParams["statement_timeout"] = "15000"
	pc.ConnConfig.RuntimeParams["lock_timeout"] = "2000"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, errors.New("fleet controller DB unavailable")
	}
	var ok bool
	want := "off"
	if readOnly {
		want = "on"
	}
	err = pool.QueryRow(ctx, `SELECT current_database()='stoarama' AND current_user='stoarama'
 AND current_setting('transaction_isolation')='read committed'
 AND current_setting('transaction_read_only')=$1`, want).Scan(&ok)
	if err != nil || !ok {
		pool.Close()
		return nil, errors.New("fleet controller DB identity refused")
	}
	return pool, nil
}

func fleetGuard(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, w collation.HourWork) error {
	var ok bool
	err := pool.QueryRow(ctx, `SELECT collation_v2_recovery_scope_of($1,true)
 AND EXISTS(SELECT 1 FROM r2_retirement_writer_fences WHERE bucket=$2 AND endpoint_sha256=$3)
 AND NOT EXISTS(SELECT 1 FROM recording_collation_hours WHERE recording_id=$4 AND local_date=$5::date AND delivery_hour=$6 AND generation=2)`,
		w.HourID, client.Bucket(), client.EndpointSHA256(), w.RecordingID, w.LocalDate, w.DeliveryHour).Scan(&ok)
	if err != nil || !ok {
		return errors.New("fleet recovery scope, fence or hour identity refused")
	}
	return nil
}
func sameFleetSource(planned, current collation.Clip) bool {
	// Older frozen worklists may omit capture indicators. The actual catalog
	// supplies them below; reject a supplied value that disagrees.
	if (planned.CaptureAttemptID != "" && planned.CaptureAttemptID != current.CaptureAttemptID) ||
		(planned.CaptureLeaseToken != "" && planned.CaptureLeaseToken != current.CaptureLeaseToken) ||
		(planned.CaptureSequence != 0 && planned.CaptureSequence != current.CaptureSequence) ||
		planned.CaptureLeaseOrdinal != 0 {
		return false
	}
	planned.CaptureAttemptID = current.CaptureAttemptID
	planned.CaptureLeaseToken = current.CaptureLeaseToken
	planned.CaptureSequence = current.CaptureSequence
	return reflect.DeepEqual(planned, current)
}

// prepareFleetWork revalidates the immutable exact source set before granting
// or writing anything. The raw lease tokens remain in Jelly process memory.
func prepareFleetWork(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, in fleetInput) (collation.HourWork, map[int64]collation.Clip, error) {
	var w collation.HourWork
	b, err := fleetReadPinned(*in.worklist, *in.workSHA, 4<<20)
	if err != nil {
		return w, nil, err
	}
	ws, err := collation.ReadWorklist(bytes.NewReader(b))
	if err != nil || len(ws) != 1 {
		return w, nil, errors.New("fleet requires exactly one reviewed local hour")
	}
	w = ws[0]
	want, err := collation.HourIDFor(w.BatchID, w.RecordingID, w.LocalDate, w.DeliveryHour)
	if err != nil || want != w.HourID || !collation.IsRecoveryBatch(w.BatchID) || w.Restore != nil ||
		w.SupersedesHourID != "" || w.SupersedesHourRecordID != 0 {
		return w, nil, errors.New("fleet new gen2 hour required")
	}
	if err = fleetGuard(ctx, pool, client, w); err != nil {
		return w, nil, err
	}
	rec, err := loadCollationRecording(ctx, pool, w.RecordingID)
	if err != nil || rec.timezone != w.Timezone || rec.namingProfile != w.NamingProfile || rec.folderName != w.FolderName || !reflect.DeepEqual(rec.metadata, w.Metadata) {
		return w, nil, errors.New("fleet recording identity differs")
	}
	loc, err := time.LoadLocation(w.Timezone)
	if err != nil {
		return w, nil, errors.New("fleet timezone refused")
	}
	d, err := time.Parse("2006-01-02", w.LocalDate)
	if err != nil {
		return w, nil, errors.New("fleet day refused")
	}
	start := time.Date(d.Year(), d.Month(), d.Day(), 7+w.DeliveryHour, 0, 0, 0, loc)
	if !w.ScheduledStart.Equal(start) || !w.ScheduledEnd.Equal(start.Add(time.Hour)) {
		return w, nil, errors.New("fleet scheduled hour differs")
	}
	ledger, err := fleetReadPinned(*in.ledger, *in.ledgerSHA, 128<<20)
	if err != nil {
		return w, nil, err
	}
	repairs, err := parseRepairLedger(*in.ledger, ledger)
	if err != nil || repairs == nil {
		return w, nil, errors.New("fleet authoritative repair ledger refused")
	}
	raw, err := loadCollationClips(ctx, pool, w.RecordingID, w.ScheduledStart, w.ScheduledEnd, nil, rec.clipSeconds)
	if err != nil || len(raw) != len(w.Clips) {
		return w, nil, errors.New("fleet live source membership differs")
	}
	originals := make(map[int64]collation.Clip, len(raw))
	for _, c := range raw {
		if c.Purged {
			return w, nil, errors.New("fleet original source purged")
		}
		originals[c.ClipID] = c
	}
	effective, err := repairedSources(raw, repairs)
	if err != nil {
		return w, nil, errors.New("fleet repaired source unavailable")
	}
	planned := make(map[int64]collation.Clip, len(w.Clips))
	for _, c := range w.Clips {
		if _, duplicate := planned[c.ClipID]; duplicate {
			return w, nil, errors.New("fleet duplicate source")
		}
		planned[c.ClipID] = c
	}
	for _, c := range effective {
		old, ok := planned[c.ClipID]
		if !ok || !sameFleetSource(old, c) {
			return w, nil, errors.New("fleet reviewed source identity differs")
		}
		if c.CaptureLeaseToken != "" && !*in.ordinals {
			return w, nil, errors.New("fleet capture lease ordinals not enabled")
		}
		if o := originals[c.ClipID]; c.ObjectKey != o.ObjectKey {
			var exact bool
			err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM repair_recovery_scope
 WHERE clip_id=$1 AND bucket=$2 AND original_key=$3 AND original_size=$4 AND original_sha256=$5
 AND repaired_key=$6 AND repaired_size=$7 AND repaired_sha256=$8)
 AND EXISTS(SELECT 1 FROM repair_recovery_closed)
 AND r2_owner_keep_held($2,$6)`, c.ClipID, c.Bucket, o.ObjectKey, o.SizeBytes, o.SHA256, c.ObjectKey, c.SizeBytes, c.SHA256).Scan(&exact)
			if err != nil || !exact {
				return w, nil, errors.New("fleet repaired source outside held exact scope")
			}
		}
	}
	// loadCollationClips is ordered by start and ID, so first-seen ordinals
	// are deterministic. Compare the real gate on every candidate pair.
	w.Clips, err = collation.FleetLeaseClips(effective)
	if err != nil {
		return w, nil, err
	}
	media := collation.ClipMedia{Playable: true, CodecSignature: "fleet-proof", FrameSeconds: 0.04}
	policy := collation.DefaultSeamPolicy()
	for i := range effective {
		for j := range effective {
			evidence := collation.MatchEvidence{Verdict: collation.MatchContinuous}
			if collation.MetadataGate(policy, effective[i], effective[j], media, media) != collation.MetadataGate(policy, w.Clips[i], w.Clips[j], media, media) ||
				!reflect.DeepEqual(collation.DecideSeam(policy, effective[i], effective[j], media, media, &evidence),
					collation.DecideSeam(policy, w.Clips[i], w.Clips[j], media, media, &evidence)) {
				return w, nil, errors.New("fleet lease ordinal gate differs")
			}
		}
	}
	return w, originals, nil
}

type fleetLeaseMarker struct {
	HourID       string `json:"hour_id"`
	LeaseWorkSHA string `json:"lease_work_sha256"`
	Receipt      string `json:"receipt_path"`
	RemoteRoot   string `json:"remote_root"`
}

func fleetMarkerPath(hour string) (string, error) {
	dir := filepath.Join(os.Getenv("HOME"), "stoarama-keep20-stitch-gap", "fleet-leases")
	real, err := filepath.EvalSymlinks(dir)
	if err != nil || real != dir {
		return "", errors.New("fleet private lease directory required")
	}
	st, err := os.Stat(dir)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0o700 {
		return "", errors.New("fleet private lease directory required")
	}
	return filepath.Join(dir, hour+".json"), nil
}
func fleetReserveLease(m fleetLeaseMarker) error {
	p, err := fleetMarkerPath(m.HourID)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.New("fleet hour already leased; reconcile, do not retry")
	}
	defer f.Close()
	if err = json.NewEncoder(f).Encode(m); err != nil {
		return errors.New("fleet lease marker failed")
	}
	if err = f.Sync(); err != nil {
		return errors.New("fleet lease marker sync failed")
	}
	dir, err := os.Open(filepath.Dir(p))
	if err != nil {
		return errors.New("fleet lease directory unavailable")
	}
	defer dir.Close()
	if err = dir.Sync(); err != nil {
		return errors.New("fleet lease directory sync failed")
	}
	return nil
}
func fleetLockLease(w collation.HourWork, r fleetReceipt, receiptPath string) (*os.File, error) {
	p, err := fleetMarkerPath(w.HourID)
	if err != nil {
		return nil, err
	}
	st, err := os.Lstat(p)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0o600 {
		return nil, errors.New("fleet exact lease marker required")
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, errors.New("fleet exact lease marker required")
	}
	fail := func() (*os.File, error) { _ = f.Close(); return nil, errors.New("fleet exact lease marker refused") }
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fail()
	}
	b, err := io.ReadAll(io.LimitReader(f, 16385))
	if err != nil || len(b) > 16384 {
		return fail()
	}
	var m fleetLeaseMarker
	if err = json.Unmarshal(b, &m); err != nil || m != (fleetLeaseMarker{HourID: w.HourID, LeaseWorkSHA: r.LeaseWorkSHA, Receipt: receiptPath, RemoteRoot: r.RemoteRoot}) {
		return fail()
	}
	return f, nil
}

func fleetStopFile(name string) bool {
	_, err := os.Lstat(filepath.Join(os.Getenv("HOME"), "stoarama-keep20-stitch-gap", name))
	return !os.IsNotExist(err)
}
func fleetMintSource(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, pinned map[int64]r2.ObjectHead, original collation.Clip, c collation.Clip, ttl time.Duration) (r2.PresignedRequest, error) {
	if ttl <= 0 || ttl > collation.FleetMaxGetTTL {
		return r2.PresignedRequest{}, errors.New("fleet TTL refused")
	}
	// Bind a live immutable catalog original on every issue; HEAD then binds
	// the precise remote generation before a GET can be signed.
	var exact bool
	err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM recording_clips WHERE id=$1 AND bucket=$2 AND object_key=$3
 AND size_bytes=$4 AND sha256=$5 AND purged_at IS NULL)`, original.ClipID, original.Bucket, original.ObjectKey, original.SizeBytes, original.SHA256).Scan(&exact)
	if err != nil || !exact {
		return r2.PresignedRequest{}, errors.New("fleet catalog source changed")
	}
	head, err := client.HeadRefusingRedirect(ctx, c.ObjectKey)
	if err != nil || head.SizeBytes != c.SizeBytes || head.ETag == "" ||
		(c.ETag != "" && strings.Trim(c.ETag, "\"") != strings.Trim(head.ETag, "\"")) {
		return r2.PresignedRequest{}, errors.New("fleet HEAD source refused")
	}
	if prior, ok := pinned[c.ClipID]; ok && (prior.ETag != head.ETag || prior.VersionID != head.VersionID || prior.SizeBytes != head.SizeBytes) {
		return r2.PresignedRequest{}, errors.New("fleet source generation changed")
	}
	pinned[c.ClipID] = head
	return client.PresignGetExactRequest(ctx, c.ObjectKey, head.ETag, head.VersionID, ttl)
}

// fleetMediaImage matches dyld's image identity lines, not its messages
// about system shared-cache or delayed images.
var fleetMediaImage = regexp.MustCompile(`^dyld\[[0-9]+\]: <[^>]+> (/.+)$`)

// fleetMediaImages uses resolved basenames and byte hashes so a versioned
// isolated copy has the same identity as the Jelly installation. The worker
// additionally requires every non-system image under its private tool root.
func fleetMediaImages(stderr, executable, isolatedRoot string) ([]string, error) {
	images := map[string]string{}
	foundExecutable := false
	for _, line := range strings.Split(stderr, "\n") {
		m := fleetMediaImage.FindStringSubmatch(line)
		if len(m) != 2 {
			continue
		}
		ip := m[1]
		if strings.HasPrefix(ip, "/System/") || strings.HasPrefix(ip, "/usr/lib/") {
			continue
		}
		resolved, err := filepath.EvalSymlinks(ip)
		if err != nil {
			return nil, errors.New("fleet loaded media image unavailable")
		}
		if isolatedRoot != "" {
			if !strings.HasPrefix(resolved, isolatedRoot+"/") {
				return nil, errors.New("fleet loaded image outside isolated toolchain")
			}
		} else if !strings.HasPrefix(resolved, "/opt/homebrew/Cellar/") {
			return nil, errors.New("fleet Jelly media image outside pinned Homebrew tree")
		}
		_, sha, err := fleetFileHash(resolved)
		name := filepath.Base(resolved)
		if err != nil || images[name] != "" {
			return nil, errors.New("fleet loaded media image identity refused")
		}
		images[name] = sha
		foundExecutable = foundExecutable || resolved == executable
	}
	if !foundExecutable || len(images) < 2 {
		return nil, errors.New("fleet actual media image trace missing")
	}
	out := make([]string, 0, len(images))
	for name, sha := range images {
		out = append(out, name+" "+sha)
	}
	sort.Strings(out)
	return out, nil
}

func fleetToolVersion(ctx context.Context, tools collation.Tools, fmpegSHA, fprobeSHA, closureSHA, isolatedRoot string) (string, error) {
	if !collationSHA256.MatchString(closureSHA) {
		return "", errors.New("fleet toolchain closure pin required")
	}
	var version string
	var closure []string
	for _, spec := range []struct{ name, path, sha string }{
		{"ffmpeg", tools.FFmpeg, fmpegSHA}, {"ffprobe", tools.FFprobe, fprobeSHA},
	} {
		p, err := exec.LookPath(spec.path)
		if err != nil {
			return "", errors.New("fleet media tool unavailable")
		}
		p, err = filepath.EvalSymlinks(p)
		if err != nil || !filepath.IsAbs(p) || !fleetHashMatches(p, spec.sha) {
			return "", errors.New("fleet media toolchain pin differs")
		}
		runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		cmd := exec.CommandContext(runCtx, p, "-version")
		// Do not pass Jelly's R2/PG environment to the version probe.
		cmd.Env = []string{"HOME=" + os.Getenv("HOME"), "PATH=/usr/bin:/bin", "DYLD_PRINT_LIBRARIES=1"}
		if isolatedRoot != "" {
			cmd.Env = append(cmd.Env, "DYLD_LIBRARY_PATH="+filepath.Join(isolatedRoot, "lib"))
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, err := cmd.Output()
		cancel()
		if err != nil {
			return "", errors.New("fleet media tool version refused")
		}
		line, _, _ := strings.Cut(string(stdout), "\n")
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, spec.name+" version 9.0.1 ") {
			return "", errors.New("fleet media tool version differs")
		}
		if spec.name == "ffmpeg" {
			version = line
		}
		images, err := fleetMediaImages(stderr.String(), p, isolatedRoot)
		if err != nil {
			return "", err
		}
		for _, image := range images {
			closure = append(closure, spec.name+" "+image)
		}
	}
	if fleetDigest([]byte(strings.Join(closure, "\n")+"\n")) != closureSHA {
		return "", errors.New("fleet loaded media toolchain closure differs")
	}
	return version, nil
}

func fleetBuild(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("fleet-build", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	in := fleetInputFlags(fs)
	execute := fs.Bool("execute", false, "issue exact GET links to pinned Sunny worker")
	remoteBin := fs.String("remote-bin", "", "exact pinned worker binary")
	remoteRoot := fs.String("remote-root", "", "fresh private worker directory")
	ffmpeg := fs.String("remote-ffmpeg", "", "absolute pinned FFmpeg")
	ffprobe := fs.String("remote-ffprobe", "", "absolute pinned FFprobe")
	ffmpegSHA := fs.String("ffmpeg-sha256", "", "reviewed FFmpeg digest")
	ffprobeSHA := fs.String("ffprobe-sha256", "", "reviewed FFprobe digest")
	closureSHA := fs.String("toolchain-closure-sha256", "", "reviewed actual loaded non-system media image digest")
	binarySHA := fs.String("binary-sha256", "", "reviewed worker/controller binary digest")
	known := fs.String("known-hosts", "", "pinned existing Jelly SSH known_hosts")
	knownSHA := fs.String("known-hosts-sha256", "", "reviewed known_hosts digest")
	receipt := fs.String("receipt", "", "exclusive metadata-only build receipt")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return errors.New("fleet build flags refused")
	}
	if *execute && *in.ordinals {
		return errors.New("fleet lease ordinal execution not yet approved")
	}
	if cfg.ValidateR2() != nil || cfg.R2Endpoint != "https://"+cfg.R2AccountID+".r2.cloudflarestorage.com" {
		return errors.New("fleet exact R2 endpoint required")
	}
	pool, err := fleetControllerPool(ctx, cfg, true)
	if err != nil {
		return err
	}
	defer pool.Close()
	client, err := r2.New(ctx, archiveR2Config(cfg, nil))
	if err != nil {
		return errors.New("fleet R2 client refused")
	}
	w, originals, err := prepareFleetWork(ctx, pool, client, in)
	if err != nil {
		return err
	}
	workSHA, err := fleetWorkHash(w)
	if err != nil {
		return err
	}
	lease := collation.FleetLease{Work: w, Host: cfg.R2AccountID + ".r2.cloudflarestorage.com", Bucket: cfg.R2Bucket, ExpiresAt: time.Now().Add(collation.FleetLeaseTTL - 5*time.Second), Net: collation.FleetMaxNet}
	if err := lease.Validate(time.Now()); err != nil {
		return err
	}
	if !*execute {
		ordinals := 0
		for _, c := range w.Clips {
			if c.CaptureLeaseOrdinal != 0 {
				ordinals++
			}
		}
		fmt.Printf("fleet dry-run hour=%s clips=%d ordinal_clips=%d gate_and_seam_pairs=%d lease_work_sha256=%s\n", w.HourID, len(w.Clips), ordinals, len(w.Clips)*len(w.Clips), workSHA)
		return nil
	}
	if fleetStopFile("STOP-A") || fleetStopFile("FLEET-SEAL") {
		return errors.New("fleet admission stopped")
	}
	exe, err := os.Executable()
	if err != nil || !fleetHashMatches(exe, *binarySHA) || !fleetHashMatches(*known, *knownSHA) {
		return errors.New("fleet controller or host pin differs")
	}
	for _, p := range []string{*remoteBin, *remoteRoot, *ffmpeg, *ffprobe, *known} {
		if !fleetPathOK(p) {
			return errors.New("fleet absolute path refused")
		}
	}
	if !strings.HasPrefix(*remoteRoot, "/Users/sunny/stoarama-keep20-fleet/") {
		return errors.New("fleet remote directory outside private root")
	}
	if !fleetPathOK(*receipt) {
		return errors.New("fleet receipt path required")
	}
	tool, err := fleetToolVersion(ctx, collation.ToolsFromEnv(), *ffmpegSHA, *ffprobeSHA, *closureSHA, "")
	if err != nil {
		return err
	}
	lease.MediaTool = tool
	isolatedRoot := filepath.Dir(filepath.Dir(*ffmpeg))
	libdir := filepath.Join(isolatedRoot, "lib")
	if filepath.Dir(*ffmpeg) != filepath.Dir(*ffprobe) || !fleetPathOK(libdir) || isolatedRoot != "/Users/sunny/stoarama-keep20-fleet/toolchain/ffmpeg-9.0.1_1" {
		return errors.New("fleet isolated media library path refused")
	}
	// All interpolated tokens are strict absolute paths or validated hex.
	// No capability, secret or URL is passed as an argument or environment.
	remote := "ulimit -c 0 && exec /usr/bin/env -i HOME=/Users/sunny PATH=/Users/sunny/.local/bin:/usr/bin:/bin:/opt/homebrew/bin " +
		"/Users/sunny/.local/bin/darma run --slot -- /usr/bin/env -i HOME=/Users/sunny PATH=/usr/bin:/bin:/opt/homebrew/bin GOTRACEBACK=none DYLD_LIBRARY_PATH=" + libdir + " " +
		*remoteBin + " collation-v2 fleet-worker --root " + *remoteRoot + " --ffmpeg " + *ffmpeg + " --ffprobe " + *ffprobe +
		" --binary-sha256 " + *binarySHA + " --ffmpeg-sha256 " + *ffmpegSHA + " --ffprobe-sha256 " + *ffprobeSHA + " --toolchain-closure-sha256 " + *closureSHA
	lease.ExpiresAt = time.Now().Add(collation.FleetLeaseTTL - 5*time.Second)
	ctx, cancel := context.WithDeadline(ctx, lease.ExpiresAt)
	defer cancel()
	sshArgs := []string{"-T", "-F", "/dev/null", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + *known, "-o", "GlobalKnownHostsFile=/dev/null", "-o", "UpdateHostKeys=no",
		"-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes", "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=10", fleetPeer}
	sshEnv := []string{"HOME=" + os.Getenv("HOME"), "PATH=/usr/bin:/bin", "SSH_AUTH_SOCK=" + os.Getenv("SSH_AUTH_SOCK")}
	// The peer is trusted; verify the exact executable and toolchain before
	// opening the capability pipe, not only from inside the worker.
	preCtx, preCancel := context.WithTimeout(ctx, 20*time.Second)
	pre := exec.CommandContext(preCtx, "/usr/bin/ssh", append(append([]string(nil), sshArgs...), "/usr/bin/shasum -a 256 "+*remoteBin+" "+*ffmpeg+" "+*ffprobe)...)
	pre.Env = sshEnv
	pre.Stderr = io.Discard
	hashes, preErr := pre.Output()
	preCancel()
	fields := strings.Fields(string(hashes))
	if preErr != nil || len(fields) != 6 || fields[0] != *binarySHA || fields[1] != *remoteBin || fields[2] != *ffmpegSHA || fields[3] != *ffmpeg || fields[4] != *ffprobeSHA || fields[5] != *ffprobe {
		return errors.New("fleet remote executable or toolchain pin differs")
	}
	// Seal checks are immediately before reserving a new hour.
	if fleetStopFile("STOP-A") || fleetStopFile("FLEET-SEAL") {
		return errors.New("fleet admission stopped")
	}
	if err := fleetReserveLease(fleetLeaseMarker{HourID: w.HourID, LeaseWorkSHA: workSHA, Receipt: *receipt, RemoteRoot: *remoteRoot}); err != nil {
		return err
	}
	out, err := os.OpenFile(*receipt, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.New("fleet receipt exists or unavailable")
	}
	defer out.Close()
	cmd := exec.CommandContext(ctx, "/usr/bin/ssh", append(append([]string(nil), sshArgs...), remote)...)

	cmd.Stderr = io.Discard
	cmd.Env = sshEnv
	rd, err := cmd.StdoutPipe()
	if err != nil {
		return errors.New("fleet child pipe unavailable")
	}
	wr, err := cmd.StdinPipe()
	if err != nil {
		return errors.New("fleet child pipe unavailable")
	}
	if err = cmd.Start(); err != nil {
		return errors.New("fleet SSH start failed")
	}
	guard := func(ctx context.Context) error {
		// STOP-A seals new hours; only an incident FLEET-SEAL cancels an
		// already admitted local-only build. It never interrupts an R2 PUT.
		if fleetStopFile("FLEET-SEAL") {
			return errors.New("fleet issuer sealed")
		}
		return fleetGuard(ctx, pool, client, w)
	}
	pinned := make(map[int64]r2.ObjectHead, len(w.Clips))
	build, err := collation.ServeFleetSources(ctx, rd, wr, lease, func(ctx context.Context, c collation.Clip, ttl time.Duration) (r2.PresignedRequest, error) {
		return fleetMintSource(ctx, pool, client, pinned, originals[c.ClipID], c, ttl)
	}, guard, time.Now, func(e collation.FleetAuditEvent) {
		b, _ := json.Marshal(e)
		log.Printf("fleet_source %s", b) // typed metadata only
	})
	_ = wr.Close()
	if err != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if err != nil || waitErr != nil {
		return errors.New("fleet local build failed or unverified")
	}
	r := fleetReceipt{HourID: w.HourID, WorklistSHA: *in.workSHA, LedgerSHA: *in.ledgerSHA, LeaseWorkSHA: workSHA,
		BinarySHA: *binarySHA, FFmpegSHA: *ffmpegSHA, FFprobeSHA: *ffprobeSHA, ClosureSHA: *closureSHA, MediaTool: tool, RemoteRoot: *remoteRoot, LeaseOrdinals: *in.ordinals, FleetBuildResult: build}
	if err = json.NewEncoder(out).Encode(r); err != nil {
		return errors.New("fleet build receipt failed")
	}
	if err = out.Sync(); err != nil {
		return errors.New("fleet build receipt sync failed")
	}
	fmt.Printf("fleet local build verified hour=%s manifest_sha256=%s\n", w.HourID, build.ManifestSHA)
	return nil
}

// The fixed inner env -i launcher supplies exactly these four non-secret
// controls. Reject every unexpected variable rather than trying to enumerate
// potential credential names (including names future auth paths may use).
func fleetWorkerEnvAllowed(env []string) bool {
	seen := map[string]bool{}
	for _, entry := range env {
		name, value, ok := strings.Cut(entry, "=")
		if !ok || value == "" || seen[name] {
			return false
		}
		switch name {
		case "HOME", "PATH", "GOTRACEBACK", "DYLD_LIBRARY_PATH":
			seen[name] = true
		default:
			return false
		}
	}
	return len(seen) == 4
}

func fleetWorker(ctx context.Context, args []string, rd io.Reader, wr io.Writer) error {
	fs := flag.NewFlagSet("fleet-worker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	root := fs.String("root", "", "fresh private local root")
	fm := fs.String("ffmpeg", "", "absolute pinned FFmpeg")
	fp := fs.String("ffprobe", "", "absolute pinned FFprobe")
	binarySHA := fs.String("binary-sha256", "", "worker digest")
	fmSHA := fs.String("ffmpeg-sha256", "", "FFmpeg digest")
	fpSHA := fs.String("ffprobe-sha256", "", "FFprobe digest")
	closureSHA := fs.String("toolchain-closure-sha256", "", "actual loaded non-system media image digest")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return errors.New("fleet worker flags refused")
	}
	if !fleetWorkerEnvAllowed(os.Environ()) {
		return errors.New("fleet worker non-sterile environment refused")
	}
	for _, p := range []string{*root, *fm, *fp} {
		if !fleetPathOK(p) {
			return errors.New("fleet worker path refused")
		}
	}
	if !strings.HasPrefix(*root, "/Users/sunny/stoarama-keep20-fleet/") {
		return errors.New("fleet worker root refused")
	}
	exe, err := os.Executable()
	if err != nil || !fleetHashMatches(exe, *binarySHA) {
		return errors.New("fleet worker binary pin differs")
	}
	isolatedRoot := filepath.Dir(filepath.Dir(*fm))
	if filepath.Dir(*fm) != filepath.Dir(*fp) || isolatedRoot != "/Users/sunny/stoarama-keep20-fleet/toolchain/ffmpeg-9.0.1_1" || os.Getenv("DYLD_LIBRARY_PATH") != filepath.Join(isolatedRoot, "lib") {
		return errors.New("fleet isolated media library path refused")
	}
	tools := collation.Tools{FFmpeg: *fm, FFprobe: *fp}
	version, err := fleetToolVersion(ctx, tools, *fmSHA, *fpSHA, *closureSHA, isolatedRoot)
	if err != nil {
		return err
	}
	var lease collation.FleetLease
	if err := collation.ReadFleetFrame(rd, &lease); err != nil {
		return err
	}
	if err := lease.Validate(time.Now()); err != nil {
		return err
	}
	if lease.ReadBenchmark {
		return errors.New("fleet build worker refuses benchmark lease")
	}
	for _, c := range lease.Work.Clips {
		if c.CaptureLeaseOrdinal != 0 {
			return errors.New("fleet lease ordinal execution not yet approved")
		}
	}
	if lease.MediaTool == "" || version != lease.MediaTool {
		return errors.New("fleet media version differs")
	}
	ctx, cancel := context.WithDeadline(ctx, lease.ExpiresAt)
	defer cancel()
	var need uint64 = 3_500_000_000
	for _, c := range lease.Work.Clips {
		need += 2 * uint64(c.SizeBytes)
	}
	parent := filepath.Dir(*root)
	p, err := filepath.EvalSymlinks(parent)
	if err != nil || p != parent {
		return errors.New("fleet private parent refused")
	}
	st, err := os.Stat(parent)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0o700 {
		return errors.New("fleet private parent refused")
	}
	var fsstat syscall.Statfs_t
	if err = syscall.Statfs(parent, &fsstat); err != nil || uint64(fsstat.Bavail)*uint64(fsstat.Bsize) < need {
		return errors.New("fleet disk reserve refused")
	}
	if err = os.Mkdir(*root, 0o700); err != nil {
		return errors.New("fleet worker root already exists or refused")
	}
	scratch, publish := filepath.Join(*root, "scratch"), filepath.Join(*root, "publish")
	for _, p := range []string{scratch, publish} {
		if err = os.Mkdir(p, 0o700); err != nil {
			return errors.New("fleet worker scratch refused")
		}
	}
	store := collation.NewFleetSourceStore(lease, rd, wr, publish)
	// Local artifacts have no R2-verified timestamps. The Jelly publisher
	// assigns actual read-back timestamps, never trusts the local clock.
	env := collation.Env{Tools: tools, Policy: collation.DefaultSeamPolicy(), ScratchRoot: scratch, Store: store, MediaTool: version,
		CPU: make(chan struct{}, 6), Net: make(chan struct{}, lease.Net), Now: func() time.Time { return time.Time{} }}
	m, err := collation.ProcessHour(ctx, env, lease.Work)
	if err != nil {
		return errors.New("fleet local hour processing failed")
	}
	body, err := collation.MarshalManifest(m)
	if err != nil {
		return errors.New("fleet manifest encoding failed")
	}
	return store.Built(fleetDigest(body))
}

// fleetManifest checks the exact local manifest and all immutable work/source
// accounting before the first wire write. The receipt binds worker success.
func fleetManifest(w collation.HourWork, m collation.HourManifest, r fleetReceipt) error {
	if err := m.Validate(); err != nil {
		return errors.New("fleet local manifest invalid")
	}
	if m.HourID != w.HourID || m.BatchID != w.BatchID || m.RecordingID != w.RecordingID || m.LocalDate != w.LocalDate ||
		m.DeliveryHour != w.DeliveryHour || m.Timezone != w.Timezone || !m.ScheduledStart.Equal(w.ScheduledStart) ||
		!m.ScheduledEnd.Equal(w.ScheduledEnd) || m.SupersedesHourID != w.SupersedesHourID || m.SeamPolicy != collation.DefaultSeamPolicy() ||
		m.MediaTool != r.MediaTool || !m.CreatedAt.IsZero() || len(m.Clips) != len(w.Clips) {
		return errors.New("fleet local manifest differs from reviewed work")
	}
	byID := map[int64]collation.Clip{}
	for _, c := range w.Clips {
		byID[c.ClipID] = c
	}
	verified := map[int64]bool{}
	for _, id := range r.VerifiedClipIDs {
		if _, ok := byID[id]; !ok || verified[id] {
			return errors.New("fleet receipt source set differs")
		}
		verified[id] = true
	}
	for _, c := range m.Clips {
		expected, ok := byID[c.Clip.ClipID]
		if !ok || !reflect.DeepEqual(expected, c.Clip) || (!verified[c.Clip.ClipID] && c.Disposition != "duplicate") {
			return errors.New("fleet local source differs from receipt")
		}
		delete(byID, c.Clip.ClipID)
	}
	if len(byID) != 0 {
		return errors.New("fleet local manifest source omitted")
	}
	parts := map[int64]collation.ClipDisposition{}
	for _, d := range m.Clips {
		parts[d.Clip.ClipID] = d
	}
	seams := map[[2]int64]collation.SeamDecision{}
	for _, seam := range m.Seams {
		pair := [2]int64{seam.PrevClipID, seam.NextClipID}
		if _, ok := seams[pair]; ok {
			return errors.New("fleet duplicate seam proof")
		}
		if _, ok := parts[pair[0]]; !ok {
			return errors.New("fleet foreign seam source")
		}
		if _, ok := parts[pair[1]]; !ok {
			return errors.New("fleet foreign seam source")
		}
		seams[pair] = seam
	}
	for _, o := range m.Outputs {
		for i := 1; i < len(o.SourceClipIDs); i++ {
			a, b := parts[o.SourceClipIDs[i-1]], parts[o.SourceClipIDs[i]]
			seam, ok := seams[[2]int64{a.Clip.ClipID, b.Clip.ClipID}]
			if !ok || seam.Decision != collation.DecisionJoin || seam.Match == nil || seam.Match.Verdict != collation.MatchContinuous ||
				collation.MetadataGate(m.SeamPolicy, a.Clip, b.Clip, a.Media, b.Media) != "" {
				return errors.New("fleet output adjacency lacks exact continuity proof")
			}
		}
		rel, err := collation.DeliveryPath(w, o.StartUTC, o.EndUTC, o.Part, o.Parts)
		if err != nil || rel != o.NASRelativePath || o.ObjectKey != collation.ObjectKey(w.BatchID, o.SHA256) || !o.R2VerifiedAt.IsZero() || !collationSHA256.MatchString(o.SHA256) {
			return errors.New("fleet local output identity differs")
		}
	}
	return nil
}

func fleetPublishGuard(ctx context.Context, pool *pgxpool.Pool, client *r2.Client, w collation.HourWork) error {
	if !fleetStopFile("STOP-A") || fleetStopFile("FLEET-SEAL") {
		return errors.New("fleet publish requires quiet boundary")
	}
	var open int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM r2_retirement_writer_operations WHERE completed_at IS NULL`).Scan(&open); err != nil || open != 0 {
		return errors.New("fleet publish requires drained writer intents")
	}
	return fleetGuard(ctx, pool, client, w)
}

func fleetPublish(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("fleet-publish", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	in := fleetInputFlags(fs)
	receipt := fs.String("receipt", "", "exact build receipt")
	receiptSHA := fs.String("receipt-sha256", "", "reviewed build receipt SHA")
	local := fs.String("local-dir", "", "private staging directory containing manifest and parts")
	apply := fs.Bool("apply", false, "publish and register exact verified gen2 output")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return errors.New("fleet publish flags refused")
	}
	if *apply && *in.ordinals {
		return errors.New("fleet lease ordinal publication not yet approved")
	}
	if !fleetPathOK(*local) {
		return errors.New("fleet staging path refused")
	}
	clean, err := filepath.EvalSymlinks(*local)
	if err != nil || clean != *local {
		return errors.New("fleet staging path refused")
	}
	st, err := os.Stat(*local)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0o700 {
		return errors.New("fleet private staging required")
	}
	b, err := fleetReadPinned(*receipt, *receiptSHA, 4<<20)
	if err != nil {
		return err
	}
	var r fleetReceipt
	if err = json.Unmarshal(b, &r); err != nil {
		return errors.New("fleet build receipt refused")
	}
	exe, exeErr := os.Executable()
	version, toolErr := fleetToolVersion(ctx, collation.ToolsFromEnv(), r.FFmpegSHA, r.FFprobeSHA, r.ClosureSHA, "")
	if exeErr != nil || !fleetHashMatches(exe, r.BinarySHA) || toolErr != nil || version != r.MediaTool {
		return errors.New("fleet publisher toolchain pin differs")
	}
	if r.WorklistSHA != *in.workSHA || r.LedgerSHA != *in.ledgerSHA || r.LeaseOrdinals != *in.ordinals {
		return errors.New("fleet build receipt pin differs")
	}
	pool, err := fleetControllerPool(ctx, cfg, !*apply)
	if err != nil {
		return err
	}
	defer pool.Close()
	if cfg.ValidateR2() != nil || cfg.R2Endpoint != "https://"+cfg.R2AccountID+".r2.cloudflarestorage.com" {
		return errors.New("fleet exact R2 endpoint required")
	}
	client, err := r2.New(ctx, archiveR2Config(cfg, pool))
	if err != nil {
		return errors.New("fleet R2 client refused")
	}
	w, _, err := prepareFleetWork(ctx, pool, client, in)
	if err != nil {
		return err
	}
	ws, err := fleetWorkHash(w)
	if err != nil || ws != r.LeaseWorkSHA || w.HourID != r.HourID {
		return errors.New("fleet exact work changed")
	}
	marker, err := fleetLockLease(w, r, *receipt)
	if err != nil {
		return err
	}
	defer marker.Close()
	key := collation.ManifestKey(w.BatchID, w.HourID)
	mp := filepath.Join(*local, filepath.FromSlash(key))
	real, err := filepath.EvalSymlinks(mp)
	if err != nil || real != mp {
		return errors.New("fleet manifest path refused")
	}
	body, err := fleetReadPinned(mp, r.ManifestSHA, 4<<20)
	if err != nil {
		return err
	}
	var m collation.HourManifest
	if err = json.Unmarshal(body, &m); err != nil {
		return errors.New("fleet local manifest refused")
	}
	if err = fleetManifest(w, m, r); err != nil {
		return err
	}
	paths := make([]string, len(m.Outputs))
	for i, o := range m.Outputs {
		p := filepath.Join(*local, filepath.FromSlash(o.ObjectKey))
		real, err := filepath.EvalSymlinks(p)
		if err != nil || real != p {
			return errors.New("fleet output path refused")
		}
		n, h, err := fleetFileHash(p)
		if err != nil || n != o.SizeBytes || h != o.SHA256 {
			return errors.New("fleet staged part identity differs")
		}
		paths[i] = p
	}
	if !*apply {
		fmt.Printf("fleet publish dry-run hour=%s parts=%d manifest_sha256=%s\n", w.HourID, len(m.Outputs), r.ManifestSHA)
		return nil
	}
	// Existing serial recovery writer remains the only wire path. Require
	// the operator's natural quiet boundary and never settle or retry here.
	if err = fleetPublishGuard(ctx, pool, client, w); err != nil {
		return err
	}
	if _, err = client.HeadRefusingRedirect(ctx, key); !r2.IsNotFound(err) {
		return errors.New("fleet destination manifest not strictly absent")
	}
	writer := client.ForCollationRecovery(w.HourID)
	for i, o := range m.Outputs {
		if err = fleetPublishGuard(ctx, pool, client, w); err != nil {
			return err
		}
		f, err := os.Open(paths[i])
		if err != nil {
			return errors.New("fleet staged part unavailable")
		}
		_, _, err = writer.PutReaderIfAbsentVerified(ctx, o.ObjectKey, "video/mp4", f, o.SizeBytes, o.SHA256)
		_ = f.Close()
		if err != nil {
			return errors.New("fleet admitted part write unverified; stop for reconciliation")
		}
		if err = pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&m.Outputs[i].R2VerifiedAt); err != nil {
			return errors.New("fleet verified timestamp unavailable")
		}
	}
	if err = pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&m.CreatedAt); err != nil {
		return errors.New("fleet manifest timestamp unavailable")
	}
	if err = fleetPublishGuard(ctx, pool, client, w); err != nil {
		return err
	}
	if err = m.Validate(); err != nil {
		return errors.New("fleet verified manifest invalid")
	}
	final, err := collation.MarshalManifest(m)
	if err != nil {
		return errors.New("fleet final manifest refused")
	}
	_, _, err = writer.PutReaderIfAbsentVerified(ctx, key, "application/json", bytes.NewReader(final), int64(len(final)), fleetDigest(final))
	if err != nil {
		return errors.New("fleet admitted manifest write unverified; stop for reconciliation")
	}
	summary, err := registerCollation(ctx, pool, collation.R2Store{Client: client}, []collation.HourWork{w}, false)
	if err != nil || summary.Registered != 1 {
		return errors.New("fleet registration unverified; stop for reconciliation")
	}
	fmt.Printf("fleet registered hour=%s manifest_sha256=%s parts=%d\n", w.HourID, fleetDigest(final), len(m.Outputs))
	return nil
}
