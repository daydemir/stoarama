package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/joinedrecording"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/recordingnaming"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

const collationV2Usage = `usage:
  stoaramactl collation-v2 plan --scope backfill|nightly --out worklist.jsonl --repair-ledger FILE [--broken-ids FILE] [--recordings 1,2] [--hour-ids FILE] [--date YYYY-MM-DD | --days N]
  stoaramactl collation-v2 plan --scope days --day-list FILE --out worklist.jsonl [--broken-ids FILE] [--recovery-batch recovery-NAME] --repair-ledger FILE
    FILE lines: recording_id,YYYY-MM-DD[,delivery_hour]; any recording status.
    An hour already registered is planned as a restore of its exact registered
    outputs (its batch, content-addressed keys); run republishes them only if
    the rebuild is byte-identical (outcome restored), else reports differs and
    publishes nothing, and register keeps the row (already_registered). An hour
    with a purged source is reported unavailable and not planned.
    --recovery-batch (days scope only) names only unregistered hours; under the
    writer fence a new hour is admitted only in a fresh recovery- batch.
    Every plan requires an authoritative --repair-ledger FILE snapshot.
    An exact restore is refused if its registered source identities differ
    from the catalog and repair ledger; restore never changes its sources.
  stoaramactl collation-v2 run --worklist FILE|r2:KEY|r2prefix:PREFIX --scratch DIR --results FILE [--hour-workers N --cpu N --net N --publish-dir DIR --keep-scratch --recovery-scope --profile]
  stoaramactl collation-v2 fleet-build --worklist FILE --worklist-sha256 SHA --repair-ledger FILE --repair-ledger-sha256 SHA [--execute with exact pinned peer/artifact flags]
  stoaramactl collation-v2 fleet-publish --worklist FILE --worklist-sha256 SHA --repair-ledger FILE --repair-ledger-sha256 SHA --receipt FILE --receipt-sha256 SHA --local-dir DIR [--apply]
  stoaramactl collation-v2 register --worklist FILE|r2:KEY|r2prefix:PREFIX [--dry-run --profile]
  stoaramactl collation-v2 settle-recovery [--apply]
  stoaramactl collation-v2 put-worklist --worklist FILE --key r2-key`

// NightlyBatchID names the rolling generation-2 batch for closed local days.
const NightlyBatchID = "nightly-collation-v2"

func runCollationV2(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(collationV2Usage)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	fs := flag.NewFlagSet("collation-v2 "+args[0], flag.ExitOnError)
	switch args[0] {
	case "fleet-build":
		if err := fleetBuild(ctx, cfg, args[1:]); err != nil {
			log.Fatal(err)
		}
	case "fleet-publish":
		if err := fleetPublish(ctx, cfg, args[1:]); err != nil {
			log.Fatal(err)
		}
	case "plan":
		scope := fs.String("scope", "", "backfill|nightly|days")
		dayList := fs.String("day-list", "", "days: file of recording_id,YYYY-MM-DD[,delivery_hour] lines")
		out := fs.String("out", "", "worklist output path")
		broken := fs.String("broken-ids", "", "file of known-unplayable clip ids (one per line)")
		repairLedger := fs.String("repair-ledger", "", "required: authoritative TSV export of the Jelly repair ledger (clip_id, status, orig_sha256, repaired_key, repaired_size, repaired_sha256)")
		recordings := fs.String("recordings", "", "optional comma-separated recording ids")
		hourIDs := fs.String("hour-ids", "", "optional file of hour ids to keep")
		date := fs.String("date", "", "nightly: local date to plan (default: the last --days closed days in each recording's timezone)")
		days := fs.Int("days", 2, "nightly: how many closed local days to (re)plan; published hours are skipped by run")
		recoveryBatch := fs.String("recovery-batch", "", "days: plan every unregistered hour into this fresh recovery- batch (collation_v2_recovery_scope)")
		_ = fs.Parse(args[1:])
		if *out == "" || (*scope != "backfill" && *scope != "nightly" && *scope != "days") || (*scope == "days") != (*dayList != "") ||
			(*scope == "days" && (*recordings != "" || *hourIDs != "" || *date != "")) ||
			(*recoveryBatch != "" && (*scope != "days" || !collation.IsRecoveryBatch(*recoveryBatch))) {
			log.Fatal(collationV2Usage)
		}
		if *repairLedger == "" {
			log.Fatal("collation planning requires --repair-ledger FILE")
		}
		pool := mustCollationPool(ctx, cfg)
		defer pool.Close()
		if *recoveryBatch != "" {
			if err := requireFreshRecoveryBatch(ctx, pool, collation.R2Store{Client: mustArchiveR2Client(ctx, cfg, pool)}, *recoveryBatch); err != nil {
				log.Fatal(err)
			}
		}
		opts := collationPlanOptions{scope: *scope, date: *date, days: *days, now: time.Now(), recoveryBatch: *recoveryBatch}
		var err error
		if opts.broken, err = readIDSet(*broken); err != nil {
			log.Fatal(err)
		}
		if opts.repairs, err = readRepairLedger(*repairLedger); err != nil {
			log.Fatal(err)
		}
		if opts.recordings, err = parseIDList(*recordings); err != nil {
			log.Fatal(err)
		}
		if opts.hourIDs, err = readLineSet(*hourIDs); err != nil {
			log.Fatal(err)
		}
		if opts.dayList, err = readDayList(*dayList); err != nil {
			log.Fatal(err)
		}
		plan, err := planCollation(ctx, pool, opts)
		if err != nil {
			log.Fatal(err)
		}
		work := plan.work
		if err := writeWorklist(*out, work); err != nil {
			log.Fatal(err)
		}
		for _, id := range plan.unavailable {
			fmt.Printf("unavailable %s\n", id)
		}
		clips, purged, knownBroken, restore := 0, 0, 0, 0
		for _, w := range work {
			if w.Restore != nil {
				restore++
			}
			clips += len(w.Clips)
			for _, c := range w.Clips {
				if c.Purged {
					purged++
				}
				if c.KnownBroken {
					knownBroken++
				}
			}
		}
		fmt.Printf("hours=%d restore=%d unavailable=%d registered_without_outputs=%d clips=%d purged=%d known_broken=%d out=%s\n",
			len(work), restore, len(plan.unavailable), plan.registeredEmpty, clips, purged, knownBroken, *out)
	case "run":
		worklist := fs.String("worklist", "", "worklist path or r2:KEY")
		scratch := fs.String("scratch", "", "scratch directory")
		results := fs.String("results", "", "results JSONL (appended)")
		hourWorkers := fs.Int("hour-workers", max(runtime.NumCPU()/2, 2), "hours processed concurrently")
		cpu := fs.Int("cpu", runtime.NumCPU(), "concurrent ffmpeg/ffprobe processes")
		net := fs.Int("net", 32, "concurrent downloads")
		publishDir := fs.String("publish-dir", "", "publish outputs and manifests to this local dir instead of R2 (canary/dry run)")
		keepScratch := fs.Bool("keep-scratch", false, "keep downloaded sources per hour (canary review)")
		recoveryScope := fs.Bool("recovery-scope", false, "admit each hour's R2 writes only as a collation_v2_recovery_scope write (passes the writer fence)")
		profile := fs.Bool("profile", false, "report metadata-only source, build, publication and recovery write phase timings")
		_ = fs.Parse(args[1:])
		if *worklist == "" || *scratch == "" || *results == "" || *hourWorkers < 1 || *cpu < 1 || *net < 1 || (*recoveryScope && *publishDir != "") {
			log.Fatal(collationV2Usage)
		}
		pool := mustCollationPool(ctx, cfg)
		defer pool.Close()
		client := mustArchiveR2Client(ctx, cfg, pool)
		if *profile {
			client = client.WithCollationRecoveryProfile(func(t r2.CollationRecoveryTiming) {
				log.Printf("collation recovery profile hour=%s operation_id=%d bytes=%d phase=%s started_ns=%d elapsed_ns=%d ok=%t",
					t.HourID, t.OperationID, t.SizeBytes, t.Phase, t.StartedAt.UnixNano(), t.Elapsed.Nanoseconds(), t.OK)
			})
		}
		store := collation.R2Store{Client: client}
		work, err := loadWorklist(ctx, store, *worklist)
		if err != nil {
			log.Fatal(err)
		}
		tools := collation.ToolsFromEnv()
		version, err := tools.Version(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if err := os.MkdirAll(*scratch, 0o700); err != nil {
			log.Fatal(err)
		}
		rf, err := os.OpenFile(*results, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			log.Fatal(err)
		}
		defer rf.Close()
		env := collation.Env{Tools: tools, Policy: collation.DefaultSeamPolicy(), ScratchRoot: *scratch, Store: store, MediaTool: version,
			CPU: make(chan struct{}, *cpu), Net: make(chan struct{}, *net), Now: time.Now, KeepScratch: *keepScratch, Profile: *profile}
		var existence collation.ExistenceChecker = store
		if *recoveryScope {
			// The database admits each hour's writes: restores of registered
			// hours in their own batch, new hours only in a fresh recovery- batch.
			env.HourStore = store.CollationRecoveryStore
		}
		if *publishDir != "" {
			local := collation.LocalPublishStore{R2Store: store, Dir: *publishDir}
			env.Store, existence = local, local
		}
		log.Printf("collation-v2 run: hours=%d hour_workers=%d cpu=%d net=%d publish_dir=%q recovery_scope=%t tool=%q", len(work), *hourWorkers, *cpu, *net, *publishDir, *recoveryScope, version)
		if err := collation.RunWorklist(ctx, env, existence, work, *hourWorkers, rf); err != nil {
			log.Fatal(err)
		}
	case "register":
		worklist := fs.String("worklist", "", "worklist path or r2:KEY")
		dryRun := fs.Bool("dry-run", false, "validate manifests without writing")
		profile := fs.Bool("profile", false, "report metadata-only registration phase timings")
		_ = fs.Parse(args[1:])
		if *worklist == "" {
			log.Fatal(collationV2Usage)
		}
		pool := mustCollationPool(ctx, cfg)
		defer pool.Close()
		client := mustArchiveR2Client(ctx, cfg, pool)
		store := collation.R2Store{Client: client}
		work, err := loadWorklist(ctx, store, *worklist)
		if err != nil {
			log.Fatal(err)
		}
		summary, err := registerCollationProfiled(ctx, pool, store, work, *dryRun, *profile)
		out, _ := json.Marshal(summary)
		fmt.Println(string(out))
		if err != nil {
			log.Fatal(err)
		}
	case "settle-recovery":
		apply := fs.Bool("apply", false, "complete the intents whose exact bytes R2 holds (default: report only)")
		_ = fs.Parse(args[1:])
		pool := mustCollationPool(ctx, cfg)
		defer pool.Close()
		summary, err := mustArchiveR2Client(ctx, cfg, pool).SettleCollationRecoveryIntents(ctx, *apply)
		out, _ := json.Marshal(summary)
		fmt.Println(string(out))
		if err != nil {
			log.Fatal(err)
		}
	case "put-worklist":
		worklist := fs.String("worklist", "", "local worklist path")
		key := fs.String("key", "", "R2 key")
		_ = fs.Parse(args[1:])
		if *worklist == "" || !strings.HasPrefix(*key, "collation-v2/worklists/") {
			log.Fatal(collationV2Usage)
		}
		body, err := os.ReadFile(*worklist)
		if err != nil {
			log.Fatal(err)
		}
		pool := mustCollationPool(ctx, cfg)
		defer pool.Close()
		client := mustArchiveR2Client(ctx, cfg, pool)
		if _, err := client.PutBytes(ctx, *key, "application/x-ndjson", body); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("put %s bytes=%d\n", *key, len(body))
	default:
		log.Fatal(collationV2Usage)
	}
}

// requireFreshRecoveryBatch refuses a recovery batch that has no scope row yet
// but already has an object under joined/<batch>/ in R2: such a batch is not
// fresh, and the database's first-row check sees only catalog rows and writer
// intents. Once the batch is scoped, its objects are this path's own.
func requireFreshRecoveryBatch(ctx context.Context, pool *pgxpool.Pool, store collation.R2Store, batch string) error {
	var scoped bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM collation_v2_recovery_scope WHERE batch_id=$1)`, batch).Scan(&scoped); err != nil || scoped {
		return err
	}
	prefix := "joined/" + batch + "/"
	var found string
	if err := store.Client.ListPrefix(ctx, prefix, 1, func(o r2.ObjectInfo) error {
		found = o.Key
		return nil
	}); err != nil {
		return err
	}
	if found != "" {
		return fmt.Errorf("recovery batch %s is not fresh: R2 already holds %s", batch, found)
	}
	return nil
}

func mustCollationPool(ctx context.Context, cfg config.Config) *pgxpool.Pool {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		log.Fatal("invalid database configuration")
	}
	poolCfg.MaxConns = 4
	poolCfg.ConnConfig.RuntimeParams["application_name"] = "stoarama-collation-v2"
	poolCfg.ConnConfig.RuntimeParams["statement_timeout"] = "300s"
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		log.Fatalf("connect database: %v", err)
	}
	return pool
}

func loadWorklist(ctx context.Context, store collation.R2Store, ref string) ([]collation.HourWork, error) {
	if prefix, ok := strings.CutPrefix(ref, "r2prefix:"); ok {
		if !strings.HasPrefix(prefix, "collation-v2/worklists/") {
			return nil, fmt.Errorf("worklist prefix must be under collation-v2/worklists/")
		}
		var keys []string
		if err := store.Client.ListPrefix(ctx, prefix, 0, func(o r2.ObjectInfo) error {
			if strings.HasSuffix(o.Key, ".jsonl") {
				keys = append(keys, o.Key)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		seen := map[string]bool{}
		var all []collation.HourWork
		for _, key := range keys {
			work, err := loadWorklist(ctx, store, "r2:"+key)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", key, err)
			}
			for _, w := range work {
				if !seen[w.HourID] {
					seen[w.HourID] = true
					all = append(all, w)
				}
			}
		}
		return all, nil
	}
	if key, ok := strings.CutPrefix(ref, "r2:"); ok {
		body, err := store.Client.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		return collation.ReadWorklist(bytes.NewReader(body))
	}
	f, err := os.Open(ref)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return collation.ReadWorklist(f)
}

func writeWorklist(path string, work []collation.HourWork) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	for _, h := range work {
		if err := enc.Encode(h); err != nil {
			f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func readLineSet(path string) (map[string]bool, error) {
	if path == "" {
		return nil, nil
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, line := range strings.Split(string(body), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			out[line] = true
		}
	}
	return out, nil
}

func readIDSet(path string) (map[int64]bool, error) {
	lines, err := readLineSet(path)
	if err != nil || lines == nil {
		return map[int64]bool{}, err
	}
	out := make(map[int64]bool, len(lines))
	for line := range lines {
		id, err := strconv.ParseInt(line, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("bad id %q in %s", line, path)
		}
		out[id] = true
	}
	return out, nil
}

func parseIDList(raw string) (map[int64]bool, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	out := map[int64]bool{}
	for _, part := range strings.Split(raw, ",") {
		id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("bad recording id %q", part)
		}
		out[id] = true
	}
	return out, nil
}

// collationDayRequest is one requested local day (hour 0) or hour of a recording.
type collationDayRequest struct {
	recordingID int64
	localDate   string
	hour        int
}

func readDayList(path string) ([]collationDayRequest, error) {
	if path == "" {
		return nil, nil
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []collationDayRequest
	for _, line := range strings.Split(string(body), "\n") {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		parts := strings.Split(line, ",")
		if len(parts) < 2 || len(parts) > 3 {
			return nil, fmt.Errorf("bad day-list line %q", line)
		}
		r := collationDayRequest{localDate: strings.TrimSpace(parts[1])}
		if r.recordingID, err = strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64); err != nil || r.recordingID <= 0 {
			return nil, fmt.Errorf("bad day-list recording in %q", line)
		}
		if _, err := time.Parse("2006-01-02", r.localDate); err != nil {
			return nil, fmt.Errorf("bad day-list date in %q", line)
		}
		if len(parts) == 3 {
			if r.hour, err = strconv.Atoi(strings.TrimSpace(parts[2])); err != nil || r.hour < 1 || r.hour > 12 {
				return nil, fmt.Errorf("bad day-list delivery hour in %q", line)
			}
		}
		out = append(out, r)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s lists no days", path)
	}
	return out, nil
}

type collationPlanOptions struct {
	dayList []collationDayRequest
	scope   string
	date    string
	days    int
	now     time.Time
	broken  map[int64]bool
	// repairs is the Jelly repair ledger by clip id (--repair-ledger).
	repairs    map[int64]clipRepair
	recordings map[int64]bool
	hourIDs    map[string]bool
	// recoveryBatch, when set, names every planned hour in that fresh batch;
	// generation-1 supersession is still looked up in the day's own batch.
	recoveryBatch string
}

// collationDay is one planned local day for one recording.
type collationDay struct {
	batchID     string
	recordingID int64
	localDate   string
	hour        int // 0 = every delivery hour
}

// collationPlan is the planned worklist plus what the days scope left out.
type collationPlan struct {
	work []collation.HourWork
	// unavailable lists hours with a purged source (days scope).
	unavailable []string
	// registeredEmpty counts registered hours with no outputs to restore.
	registeredEmpty int
}

type collationRecording struct {
	id            int64
	timezone      string
	namingProfile string
	folderName    string
	metadata      recordingnaming.Metadata
	windowStart   string
	windowEnd     string
	clipSeconds   float64
}

// planCollation freezes the hours to (re)collate. Backfill = the approved
// good+ qualification windows of both cohorts (33 via the tier-1 run, 9 via the
// September cohort's first dates); nightly = the last closed local day of every
// active continuous 08:00-20:00 recording; days = exactly the listed days or
// hours of any recording, restoring hours that are already registered.
func planCollation(ctx context.Context, pool *pgxpool.Pool, opts collationPlanOptions) (collationPlan, error) {
	var plan collationPlan
	if opts.repairs == nil {
		return plan, fmt.Errorf("collation planning requires --repair-ledger FILE")
	}
	var days []collationDay
	switch opts.scope {
	case "days":
		for _, r := range opts.dayList {
			days = append(days, collationDay{batchID: NightlyBatchID, recordingID: r.recordingID, localDate: r.localDate, hour: r.hour})
		}
	case "backfill":
		var runID int64
		if err := pool.QueryRow(ctx, `SELECT qualification_run_id FROM recording_joined_batches WHERE batch_id=$1`, joinedrecording.Tier1BatchID).Scan(&runID); err != nil {
			return plan, fmt.Errorf("tier-1 batch: %w", err)
		}
		rows, err := pool.Query(ctx, `SELECT w.recording_id, to_char((w.window_start_at AT TIME ZONE r.cron_timezone)::date,'YYYY-MM-DD')
			FROM recording_qualification_windows w JOIN recordings r ON r.id=w.recording_id WHERE w.run_id=$1 ORDER BY 1, 2`, runID)
		if err != nil {
			return plan, err
		}
		for rows.Next() {
			d := collationDay{batchID: joinedrecording.Tier1BatchID}
			if err := rows.Scan(&d.recordingID, &d.localDate); err != nil {
				rows.Close()
				return plan, err
			}
			days = append(days, d)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return plan, err
		}
		sep := joinedrecording.CohortForBatch(joinedrecording.SeptemberBatchID)
		for i, id := range sep.RecordingIDs {
			first, err := time.Parse("2006-01-02", sep.FirstDates[i])
			if err != nil {
				return plan, err
			}
			for k := 0; k < 14; k++ {
				days = append(days, collationDay{batchID: joinedrecording.SeptemberBatchID, recordingID: id, localDate: first.AddDate(0, 0, k).Format("2006-01-02")})
			}
		}
	case "nightly":
		rows, err := pool.Query(ctx, `SELECT id, cron_timezone FROM recordings WHERE status='active' AND mode='continuous'
			AND delivery='nas_pull' AND daily_window_start='08:00'::time AND daily_window_end='20:00'::time ORDER BY id`)
		if err != nil {
			return plan, err
		}
		for rows.Next() {
			var id int64
			var tz string
			if err := rows.Scan(&id, &tz); err != nil {
				rows.Close()
				return plan, err
			}
			loc, err := time.LoadLocation(tz)
			if err != nil {
				rows.Close()
				return plan, err
			}
			if opts.date != "" {
				days = append(days, collationDay{batchID: NightlyBatchID, recordingID: id, localDate: opts.date})
				continue
			}
			for k := max(opts.days, 1); k >= 1; k-- {
				days = append(days, collationDay{batchID: NightlyBatchID, recordingID: id, localDate: opts.now.In(loc).AddDate(0, 0, -k).Format("2006-01-02")})
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return plan, err
		}
	}
	byRecording := map[int64][]collationDay{}
	var order []int64
	for _, d := range days {
		if opts.recordings != nil && !opts.recordings[d.recordingID] {
			continue
		}
		if _, ok := byRecording[d.recordingID]; !ok {
			order = append(order, d.recordingID)
		}
		byRecording[d.recordingID] = append(byRecording[d.recordingID], d)
	}
	planned := map[string]bool{}
	for _, recordingID := range order {
		rec, err := loadCollationRecording(ctx, pool, recordingID)
		if err != nil {
			return plan, err
		}
		loc, err := time.LoadLocation(rec.timezone)
		if err != nil {
			return plan, err
		}
		gen1, err := loadGen1Hours(ctx, pool, recordingID)
		if err != nil {
			return plan, err
		}
		for _, d := range byRecording[recordingID] {
			date, err := time.ParseInLocation("2006-01-02", d.localDate, loc)
			if err != nil {
				return plan, err
			}
			if rec.windowStart != "08:00:00" || rec.windowEnd != "20:00:00" {
				switch opts.scope {
				case "nightly":
					continue
				case "days":
					return plan, fmt.Errorf("recording %d window is %s-%s, not 08:00-20:00", recordingID, rec.windowStart, rec.windowEnd)
				}
			}
			dayStart := time.Date(date.Year(), date.Month(), date.Day(), 8, 0, 0, 0, loc)
			// A day that has not closed would freeze a partial clip set into a
			// create-only manifest; never plan it.
			if !opts.now.After(time.Date(date.Year(), date.Month(), date.Day(), 20, 0, 0, 0, loc).Add(15 * time.Minute)) {
				if opts.scope != "backfill" {
					return plan, fmt.Errorf("recording %d day %s is not closed yet", recordingID, d.localDate)
				}
				log.Printf("collation-v2 plan: skipping open day recording=%d date=%s", recordingID, d.localDate)
				continue
			}
			clips, err := loadCollationClips(ctx, pool, recordingID, dayStart, dayStart.Add(12*time.Hour), opts.broken, rec.clipSeconds)
			if err != nil {
				return plan, err
			}
			registered := map[int]collationRegisteredHour{}
			if opts.scope == "days" {
				if registered, err = loadRegisteredHours(ctx, pool, recordingID, d.localDate); err != nil {
					return plan, err
				}
			}
			for h := 1; h <= 12; h++ {
				if d.hour != 0 && h != d.hour {
					continue
				}
				// A registered hour is a restore in its own batch; only a new hour
				// takes the recovery batch. Generation-1 supersession is still
				// looked up in the day's own batch (d.batchID).
				reg, isRegistered := registered[h]
				batchID := d.batchID
				switch {
				case isRegistered:
					batchID = reg.batchID
				case opts.recoveryBatch != "":
					batchID = opts.recoveryBatch
				}
				hourID, err := collation.HourIDFor(batchID, recordingID, d.localDate, h)
				if err != nil {
					return plan, err
				}
				if isRegistered && hourID != reg.hourID {
					return plan, fmt.Errorf("registered hour %s differs from %s", reg.hourID, hourID)
				}
				if opts.hourIDs != nil && !opts.hourIDs[hourID] {
					continue
				}
				if planned[hourID] {
					return plan, fmt.Errorf("hour %s listed twice", hourID)
				}
				planned[hourID] = true
				if isRegistered && len(reg.restore.Outputs) == 0 {
					plan.registeredEmpty++
					continue
				}
				start := time.Date(date.Year(), date.Month(), date.Day(), 7+h, 0, 0, 0, loc)
				end := time.Date(date.Year(), date.Month(), date.Day(), 8+h, 0, 0, 0, loc)
				w := collation.HourWork{BatchID: batchID, HourID: hourID, RecordingID: recordingID, Timezone: rec.timezone, LocalDate: d.localDate,
					DeliveryHour: h, ScheduledStart: start.UTC(), ScheduledEnd: end.UTC(), NamingProfile: rec.namingProfile, FolderName: rec.folderName,
					Metadata: rec.metadata, Clips: []collation.Clip{}}
				for _, c := range clips {
					if !c.StartUTC.Before(start) && c.StartUTC.Before(end) {
						w.Clips = append(w.Clips, c)
					}
				}
				if isRegistered {
					// A restore rebuilds only the exact registered sources.
					// Refuse old raw identities that now require repair;
					// never substitute repaired bytes into a registered rebuild.
					if w.Clips, err = restoreClips(reg.clips, clips, opts.repairs); err != nil {
						return plan, fmt.Errorf("%s: %w", hourID, err)
					}
				} else if w.Clips, err = repairedSources(w.Clips, opts.repairs); err != nil {
					return plan, fmt.Errorf("%s: %w", hourID, err)
				}
				if gen1ID, ok := gen1[collationGen1Key{d.batchID, d.localDate, h}]; ok {
					w.SupersedesHourRecordID = gen1ID.id
					w.SupersedesHourID = gen1ID.hourID
				}
				if opts.scope == "days" && slices.ContainsFunc(w.Clips, func(c collation.Clip) bool { return c.Purged }) {
					plan.unavailable = append(plan.unavailable, hourID)
					continue
				}
				if isRegistered {
					w.Restore = &reg.restore
				}
				plan.work = append(plan.work, w)
			}
		}
	}
	return plan, nil
}

type collationRegisteredHour struct {
	batchID string
	hourID  string
	clips   []collation.Clip
	restore collation.RestoreHour
}

// repairStatus is a Jelly repair ledger status (ops/jelly/repair/repair.py).
type repairStatus string

const (
	// repairDone: the original is an unfinalized MP4 (no moov) and a decoded,
	// full-decode-checked copy is at repaired/<original key>.
	repairDone repairStatus = "done"
)

// clipRepair is one ledger row: the original's sha256 and its repaired copy.
type clipRepair struct {
	status      repairStatus
	originalSHA string
	key         string
	size        int64
	sha         string
}

// readRepairLedger reads a TSV export of the repair ledger, e.g.
//
//	sqlite3 -readonly -header -separator $'\t' 'file:ledger.sqlite?mode=ro' \
//	  'SELECT clip_id,status,orig_sha256,repaired_key,repaired_size,repaired_sha256 FROM clips'
func readRepairLedger(path string) (map[int64]clipRepair, error) {
	// nil means no authoritative ledger was supplied, unlike a valid
	// explicitly empty TSV. New-hour planning must preserve that distinction.
	if path == "" {
		return nil, nil
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseRepairLedger(path, body)
}

func parseRepairLedger(path string, body []byte) (map[int64]clipRepair, error) {
	out := map[int64]clipRepair{}
	lines := strings.Split(strings.TrimRight(string(body), "\n"), "\n")
	if len(lines) == 0 || lines[0] != "clip_id\tstatus\torig_sha256\trepaired_key\trepaired_size\trepaired_sha256" {
		return nil, fmt.Errorf("%s: header must be clip_id, status, orig_sha256, repaired_key, repaired_size, repaired_sha256", path)
	}
	for n, line := range lines[1:] {
		f := strings.Split(line, "\t")
		if len(f) != 6 {
			return nil, fmt.Errorf("%s line %d: want 6 fields", path, n+2)
		}
		id, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("%s line %d: bad clip id %q", path, n+2, f[0])
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("%s line %d: clip %d listed twice", path, n+2, id)
		}
		r := clipRepair{status: repairStatus(f[1]), originalSHA: f[2], key: f[3], sha: f[5]}
		if r.status == repairDone {
			if r.size, err = strconv.ParseInt(f[4], 10, 64); err != nil || r.size <= 0 || !strings.HasPrefix(r.key, "repaired/") ||
				!collationSHA256.MatchString(r.sha) || !collationSHA256.MatchString(r.originalSHA) {
				return nil, fmt.Errorf("%s line %d: clip %d is done without a repaired key, size and sha256", path, n+2, id)
			}
		}
		out[id] = r
	}
	return out, nil
}

var collationSHA256 = regexp.MustCompile(`^[0-9a-f]{64}$`)

// repairedSources points each clip the repair ledger repaired at its
// repaired/ copy: that copy's key, size and sha256, so run downloads and
// verifies exactly those bytes. The clip id and timing stay the catalog's. A
// repair must be of the clip's own catalogued bytes. A clip the ledger lists
// without a verified repaired copy must not be planned; --broken-ids may
// quarantine other clips but cannot bypass the repair ledger.
func repairedSources(clips []collation.Clip, repairs map[int64]clipRepair) ([]collation.Clip, error) {
	if repairs == nil {
		return nil, fmt.Errorf("new collation hour requires --repair-ledger FILE")
	}
	var unrepaired []int64
	for i, c := range clips {
		r, listed := repairs[c.ClipID]
		switch {
		case !listed:
		case r.status == repairDone:
			if c.KnownBroken {
				return nil, fmt.Errorf("clip %d has a completed repair but is listed in --broken-ids", c.ClipID)
			}
			if r.originalSHA != c.SHA256 || r.key != "repaired/"+c.ObjectKey {
				return nil, fmt.Errorf("repair of clip %d is not of its catalogued bytes", c.ClipID)
			}
			c.ObjectKey, c.SizeBytes, c.SHA256, c.ETag, c.Purged = r.key, r.size, r.sha, "", false
			clips[i] = c
		default:
			unrepaired = append(unrepaired, c.ClipID)
		}
	}
	if len(unrepaired) > 0 {
		return nil, fmt.Errorf("clips %v have no verified repaired source (repair ledger: not repaired); resolve the ledger or exclude those hours", unrepaired)
	}
	return clips, nil
}

// restoreClips preserves a registered hour's exact stored source identity.
// The authoritative ledger can require a repaired source, but never permits
// substituting its bytes into an old registered manifest.
func restoreClips(registered, catalog []collation.Clip, repairs map[int64]clipRepair) ([]collation.Clip, error) {
	if repairs == nil {
		return nil, fmt.Errorf("registered restore requires --repair-ledger FILE")
	}
	byID := make(map[int64]collation.Clip, len(catalog))
	for _, c := range catalog {
		byID[c.ClipID] = c
	}
	out := make([]collation.Clip, len(registered))
	for i, c := range registered {
		now, ok := byID[c.ClipID]
		if !ok {
			return nil, fmt.Errorf("registered clip %d differs from the catalog", c.ClipID)
		}
		now.KnownBroken = now.KnownBroken || c.KnownBroken
		sources, err := repairedSources([]collation.Clip{now}, repairs)
		if err != nil {
			return nil, fmt.Errorf("registered clip %d: %w", c.ClipID, err)
		}
		want := sources[0]
		if want.Bucket != c.Bucket || want.ObjectKey != c.ObjectKey || want.SizeBytes != c.SizeBytes || want.SHA256 != c.SHA256 {
			return nil, fmt.Errorf("registered clip %d differs from the required catalog/repair-ledger source; supersession required", c.ClipID)
		}
		c.Purged = want.Purged
		out[i] = c
	}
	return out, nil
}

// loadRegisteredHours maps each registered generation-2 hour of one local day
// to its batch, identity and outputs in part order.
func loadRegisteredHours(ctx context.Context, pool *pgxpool.Pool, recordingID int64, localDate string) (map[int]collationRegisteredHour, error) {
	rows, err := pool.Query(ctx, `SELECT h.delivery_hour, h.batch_id, h.hour_id, h.manifest->>'media_tool', h.manifest->'clips', o.object_key, o.size_bytes, o.sha256
		FROM recording_collation_hours h LEFT JOIN recording_collation_outputs o ON o.collation_hour_id=h.id
		WHERE h.recording_id=$1 AND h.local_date=$2::date AND h.generation=$3 ORDER BY h.delivery_hour, o.part`, recordingID, localDate, collation.Generation)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]collationRegisteredHour{}
	for rows.Next() {
		var hour int
		var r collationRegisteredHour
		var key *string
		var size *int64
		var sha *string
		var clipsRaw []byte
		if err := rows.Scan(&hour, &r.batchID, &r.hourID, &r.restore.MediaTool, &clipsRaw, &key, &size, &sha); err != nil {
			return nil, err
		}
		if prev, seen := out[hour]; seen {
			r = prev
		} else {
			var disp []collation.ClipDisposition
			if err := json.Unmarshal(clipsRaw, &disp); err != nil {
				return nil, fmt.Errorf("%s manifest clips: %w", r.hourID, err)
			}
			for _, d := range disp {
				r.clips = append(r.clips, d.Clip)
			}
		}
		if key != nil {
			r.restore.Outputs = append(r.restore.Outputs, collation.RestoreOutput{ObjectKey: *key, SizeBytes: *size, SHA256: *sha})
		}
		out[hour] = r
	}
	return out, rows.Err()
}

type collationGen1Key struct {
	batchID   string
	localDate string
	hour      int
}

type collationGen1Hour struct {
	id     int64
	hourID string
}

// loadGen1Hours maps every generation-1 joined hour of a recording to its row.
func loadGen1Hours(ctx context.Context, pool *pgxpool.Pool, recordingID int64) (map[collationGen1Key]collationGen1Hour, error) {
	rows, err := pool.Query(ctx, `SELECT id, hour_id, batch_id, to_char(local_date,'YYYY-MM-DD'), delivery_hour FROM recording_joined_hours
		WHERE recording_id=$1 AND hour_id LIKE '%__generation-1'`, recordingID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[collationGen1Key]collationGen1Hour{}
	for rows.Next() {
		var h collationGen1Hour
		var k collationGen1Key
		if err := rows.Scan(&h.id, &h.hourID, &k.batchID, &k.localDate, &k.hour); err != nil {
			return nil, err
		}
		out[k] = h
	}
	return out, rows.Err()
}

func loadCollationRecording(ctx context.Context, pool *pgxpool.Pool, id int64) (collationRecording, error) {
	rec := collationRecording{id: id}
	var metaRaw []byte
	if err := pool.QueryRow(ctx, `SELECT cron_timezone, naming_profile, folder_name, COALESCE(naming_metadata_jsonb,'{}'::jsonb),
		daily_window_start::text, daily_window_end::text, clip_duration_sec::float8 FROM recordings WHERE id=$1`, id).
		Scan(&rec.timezone, &rec.namingProfile, &rec.folderName, &metaRaw, &rec.windowStart, &rec.windowEnd, &rec.clipSeconds); err != nil {
		return rec, fmt.Errorf("recording %d: %w", id, err)
	}
	if rec.namingProfile == string(recordingnaming.ProfilePlazaHourlyV1) {
		meta, err := recordingnaming.ParseMetadata(metaRaw)
		if err != nil {
			return rec, fmt.Errorf("recording %d naming metadata: %w", id, err)
		}
		rec.metadata = meta
		folder, err := recordingnaming.BuildFolderName(recordingnaming.ProfilePlazaHourlyV1, id, meta, rec.folderName)
		if err != nil {
			return rec, err
		}
		rec.folderName = folder
	} else if strings.TrimSpace(rec.folderName) == "" {
		rec.folderName = "recordings"
	}
	return rec, nil
}

func loadCollationClips(ctx context.Context, pool *pgxpool.Pool, recordingID int64, from, to time.Time, broken map[int64]bool, nominal float64) ([]collation.Clip, error) {
	rows, err := pool.Query(ctx, `SELECT id, recording_id, COALESCE(recording_job_id,0), COALESCE(capture_attempt_id::text,''),
		COALESCE(capture_lease_token::text,''), COALESCE(capture_sequence,0), clip_start_at, clip_end_at, bucket, object_key, etag,
		size_bytes, sha256, purged_at IS NOT NULL
		FROM recording_clips WHERE recording_id=$1 AND clip_start_at >= $2 AND clip_start_at < $3 ORDER BY clip_start_at, id`, recordingID, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []collation.Clip
	for rows.Next() {
		var c collation.Clip
		if err := rows.Scan(&c.ClipID, &c.RecordingID, &c.JobID, &c.CaptureAttemptID, &c.CaptureLeaseToken, &c.CaptureSequence,
			&c.StartUTC, &c.EndUTC, &c.Bucket, &c.ObjectKey, &c.ETag, &c.SizeBytes, &c.SHA256, &c.Purged); err != nil {
			return nil, err
		}
		c.StartUTC, c.EndUTC = c.StartUTC.UTC(), c.EndUTC.UTC()
		c.KnownBroken = broken[c.ClipID]
		c.NominalSeconds = nominal
		out = append(out, c)
	}
	return out, rows.Err()
}

type collationRegisterSummary struct {
	Hours      int            `json:"hours"`
	Registered int            `json:"registered"`
	Already    int            `json:"already_registered"`
	Missing    int            `json:"manifest_missing"`
	Outputs    int            `json:"outputs"`
	ByStatus   map[string]int `json:"by_status"`
}

// registerCollation records published generation-2 manifests. It never
// mutates or deletes generation-1 rows or objects; supersession is the
// generation-2 row's pointer to the generation-1 hour.
func registerCollation(ctx context.Context, pool *pgxpool.Pool, store collation.R2Store, work []collation.HourWork, dryRun bool) (collationRegisterSummary, error) {
	return registerCollationProfiled(ctx, pool, store, work, dryRun, false)
}

func registerCollationProfiled(ctx context.Context, pool *pgxpool.Pool, store collation.R2Store, work []collation.HourWork, dryRun, profile bool) (collationRegisterSummary, error) {
	s := collationRegisterSummary{Hours: len(work), ByStatus: map[string]int{}}
	for _, w := range work {
		key := collation.ManifestKey(w.BatchID, w.HourID)
		timing := func(phase string, start time.Time, outputs int) {
			if profile {
				log.Printf("collation register profile hour=%s phase=%s outputs=%d started_ns=%d elapsed_ns=%d",
					w.HourID, phase, outputs, start.UnixNano(), time.Since(start).Nanoseconds())
			}
		}
		var exists bool
		started := time.Now()
		err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM recording_collation_hours WHERE hour_id=$1)`, w.HourID).Scan(&exists)
		timing("db_exists", started, 0)
		if err != nil {
			return s, err
		}
		if exists {
			s.Already++
			continue
		}
		started = time.Now()
		body, found, err := fetchCollationManifest(ctx, key, store.Client.Get, store.Exists)
		timing("manifest_get", started, 0)
		if err != nil {
			return s, err
		}
		if !found {
			s.Missing++
			continue
		}
		var m collation.HourManifest
		if err := json.Unmarshal(body, &m); err != nil {
			return s, fmt.Errorf("%s: %w", key, err)
		}
		if err := m.Validate(); err != nil {
			return s, fmt.Errorf("%s: %w", key, err)
		}
		if m.HourID != w.HourID || m.SupersedesHourID != w.SupersedesHourID {
			return s, fmt.Errorf("%s: manifest differs from worklist", key)
		}
		started = time.Now()
		if err := verifyCollationOutputHeads(ctx, key, m.Outputs, store.Client.Head); err != nil {
			return s, err
		}
		timing("output_heads", started, len(m.Outputs))
		s.ByStatus[m.Status]++
		s.Outputs += len(m.Outputs)
		if dryRun {
			continue
		}
		started = time.Now()
		err = insertCollationHour(ctx, pool, w, m, key, body)
		timing("db_insert", started, len(m.Outputs))
		if err != nil {
			return s, fmt.Errorf("%s: %w", key, err)
		}
		s.Registered++
	}
	return s, nil
}

// verifyCollationOutputHeads performs the same exact HEAD for every part,
// with bounded parallelism rather than substituting a prefix LIST. No
// registration can start until every part has passed its size check.
func verifyCollationOutputHeads(ctx context.Context, manifestKey string, outputs []collation.Output, head func(context.Context, string) (r2.ObjectHead, error)) error {
	var group errgroup.Group
	group.SetLimit(8)
	for _, output := range outputs {
		group.Go(func() error {
			got, err := head(ctx, output.ObjectKey)
			if err != nil || got.SizeBytes != output.SizeBytes {
				return fmt.Errorf("%s part %d: R2 object missing or wrong size", manifestKey, output.Part)
			}
			return nil
		})
	}
	return group.Wait()
}

// fetchCollationManifest reads one hour manifest. The nightly droplet publishes
// manifests while the hourly register runs, so a Get can 404 and the object can
// appear an instant later: that is retried once, and a manifest still not
// readable is reported missing (the next hourly run picks it up) rather than
// aborting every remaining hour.
func fetchCollationManifest(ctx context.Context, key string, get func(context.Context, string) ([]byte, error), exists func(context.Context, string) (bool, error)) ([]byte, bool, error) {
	body, err := get(ctx, key)
	if err == nil {
		return body, true, nil
	}
	ok, existsErr := exists(ctx, key)
	if existsErr != nil {
		return nil, false, fmt.Errorf("%s: %w", key, errors.Join(err, existsErr))
	}
	if !ok {
		return nil, false, nil
	}
	body, retryErr := get(ctx, key)
	if retryErr == nil {
		return body, true, nil
	}
	if r2.IsNotFound(err) && r2.IsNotFound(retryErr) {
		return nil, false, nil
	}
	return nil, false, fmt.Errorf("%s: %w", key, retryErr)
}

func insertCollationHour(ctx context.Context, pool *pgxpool.Pool, w collation.HourWork, m collation.HourManifest, key string, body []byte) error {
	joins, splits, included, quarantined := 0, 0, 0, 0
	for _, seam := range m.Seams {
		if seam.Decision == collation.DecisionJoin {
			joins++
		} else {
			splits++
		}
	}
	for _, c := range m.Clips {
		if c.Disposition == "included" {
			included++
		} else {
			quarantined++
		}
	}
	var supersedes *int64
	if w.SupersedesHourRecordID > 0 {
		supersedes = &w.SupersedesHourRecordID
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var hourRecordID int64
	if err := tx.QueryRow(ctx, `INSERT INTO recording_collation_hours(hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
		supersedes_joined_hour_id,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
		VALUES($1,$2,$3,$4,$5::date,$6,$7,$8,$9,encode(sha256($10::bytea),'hex'),convert_from($10::bytea,'UTF8')::jsonb,$11,$12,$13,$14,$15) RETURNING id`,
		m.HourID, m.BatchID, m.Generation, m.RecordingID, m.LocalDate, m.DeliveryHour, m.Status, supersedes, key, body,
		len(m.Clips), included, quarantined, joins, splits).Scan(&hourRecordID); err != nil {
		return err
	}
	// Keep the per-output INSERTs, triggers and transaction exactly as before,
	// but send them in one batch instead of one network round trip per part.
	if len(m.Outputs) > 0 {
		var batch pgx.Batch
		for _, o := range m.Outputs {
			batch.Queue(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,
				start_at,end_at,source_clip_ids,r2_verified_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
				hourRecordID, o.Part, o.Parts, o.ObjectKey, o.NASRelativePath, o.SizeBytes, o.SHA256, o.StartUTC, o.EndUTC, o.SourceClipIDs, o.R2VerifiedAt)
		}
		results := tx.SendBatch(ctx, &batch)
		for range m.Outputs {
			if _, err := results.Exec(); err != nil {
				_ = results.Close()
				return err
			}
		}
		if err := results.Close(); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
