package api

import (
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/util"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Day-directory NAS cleanup. Owner decision (Deniz, Nov 29, verbatim: "Yes,
// restart it"): non-Keep-Everything days outside keep 20 and Best-14 restart,
// behind their own flag (NAS_CLEANUP_DAY_NONKE_ENABLED). The per-file cleanup
// master stays hard-off (#682). A permit's mode is the one the NAS client's
// cleanup_day_refusal requires: a non-Keep-Everything plaza day directory is a
// directory-mode permit covering that date in it, every other layout is an
// exact-name list of the inventoried media. Keep Everything day units stay for
// the KE lane and are refused here. Keep20, Best-14, boundary days,
// folder/stream checks, incident, delivery and GSS holds are enforced, the
// plan's admitted bytes bound its whole deletion, and the global pilot bound
// (0280) is charged on every first permit. A directory-mode permit covers every
// dated media file and sidecar in a plaza day directory, so it may only cover a
// directory-day whose exact media set a fresh read-only stream-day NAS inventory
// (0272) recorded: same names and sizes, completed within the last 24 hours. Its
// bytes are that inventory's bytes. Nothing deletes while the 0276 database
// interlock refuses authority.

//go:embed nas_cleanup_folder_streams.json
var cleanupFolderStreamsJSON []byte

// Same bytes and digest as the NAS client's CLEANUP_FOLDER_STREAMS_SHA256.
const cleanupFolderStreamsSHA = "94efc6fe9f0b83db55be31d4c2fad7f47cff781fd01d88bc33c4c90cae0e7ab8"

const (
	nasCleanupDayMaxUnits  = 1000
	nasCleanupDayMaxNames  = 100000
	nasCleanupDayPermitTTL = 10 * time.Minute
	nasCleanupDayDigestTag = "stoarama-nas-cleanup-day-v1"
	// nasCleanupDayHeads bounds the live R2 HEADs of one KE unit check.
	nasCleanupDayHeads           = 32
	nasCleanupDayHeadTimeout     = 2 * time.Minute
	nasCleanupDayNonKEBlock      = "non-Keep-Everything day cleanup is disabled"
	nasCleanupDayKEDisabledBlock = "Keep Everything day cleanup is disabled"
	nasCleanupDayGSSHoldsBlock   = "GSS delivery source roster is not completely loaded"
	nasCleanupDayGSSIndexBlock   = "GSS delivery source roster does not cover the plan's generations index"
	nasCleanupDayNamesOnlyBlock  = "day cleanup unit names differ from its permit mode"
	nasCleanupDayBudgetBlock     = "day cleanup plan's admitted bytes are exhausted"
	nasCleanupDayHaltBlock       = "day cleanup halted at the first mismatch; reconcile the unit before any successor"
	// nasCleanupDayLaneLockSQL serializes day permits, receipts and plan admission, control and close per connection,
	// and the KE V3 retire wire (0333) for connection 13.
	nasCleanupDayLaneLockSQL = `SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'), $1::int)`
	// nasCleanupDayHaltSQL names the first unit that halts the connection's day
	// lane. A swap refused by its permit-time re-check halts the swap lane only
	// (nas_cleanup_day_swap_halts, 0306), even when it was resumed.
	nasCleanupDayHaltSQL = `SELECT u.id FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE p.connection_id=$1 AND p.mode<>'retired'
  AND ((u.attempt>0 AND u.state NOT IN ('deleted','permitted','retired','accounted'))
   OR (u.state IN ('refused','accounted','permitted')
    AND EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts r WHERE r.unit_id=u.id AND r.evidence_kind='raw_name_size')))
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_swap_halts h WHERE h.unit_id=u.id)
 ORDER BY u.plan_id,u.ordinal LIMIT 1`
	nasCleanupDayPilotBlock = "day cleanup pilot bound is exhausted"
	// nasCleanupDayInventoryBlock: a directory-mode permit deletes every dated
	// media file and sidecar in the plaza day directory, so it needs a fresh,
	// exact read-only inventory of that same directory-day (0272).
	nasCleanupDayInventoryBlock = "day cleanup directory-mode unit needs a fresh exact NAS day inventory"
	// nasCleanupDayInventoryMaxAge is how old a completed stream-day inventory
	// may be when a directory-mode unit is enabled or permitted.
	nasCleanupDayInventoryMaxAge = 24 * time.Hour
	// nasCleanupDayWindowUnknownBlock: the live ledger that defines keep-20 does
	// not name this stream, so it has no provable window and every day stays.
	nasCleanupDayWindowUnknownBlock = "the stream has no live keep-20 window in the served Best-14 ledger"
	// nasCleanupDayClientWindowBlock: this NAS release still verifies a day
	// permit against its embedded frozen pin, and the live ledger window differs
	// from it. The permit is withheld - not charged - until a release that reads
	// the permit's own live window is installed.
	nasCleanupDayClientWindowBlock = "the installed NAS client still verifies the retired pinned keep window"
	// cleanupDayPermitMargin mirrors the NAS client's CLEANUP_DAY_PERMIT_MARGIN_SEC:
	// a permit is outstanding until its expiry plus this margin.
	cleanupDayPermitMargin = 30 * time.Second
	// nasCleanupDaySwapUncoveredBlock: a swap unit names a raw clip that no
	// stitched (collated) output verifiably on the NAS covers, so it stays.
	nasCleanupDaySwapUncoveredBlock = "keep-20 swap names a raw clip with no stitched copy verifiably on the NAS"
	// nasCleanupDaySwapClientBlock: only nasSwapDayClientVersion checks a swap
	// permit's covers on the NAS before any unlink. The unit is left unchanged.
	nasCleanupDaySwapClientBlock = "keep-20 swap unit needs the swap-day NAS client release"
	nasCleanupDaySwapWindowBlock = "keep-20 swap coverage and the permit window disagree; retry"
	// nasCleanupDaySwapNamesBlock: a swap deletes exactly its approved names,
	// each present on the NAS at its named size, which is the catalogued size.
	nasCleanupDaySwapNamesBlock = "keep-20 swap names a clip not present on the NAS at its named and catalogued size"
	// nasCleanupDaySwapRecheckBlock: a swap failed its permit-time re-check on
	// the data. The unit is refused and recorded in nas_cleanup_day_swap_halts
	// (0306), which halts the swap lane, and only it, until an audited lift.
	nasCleanupDaySwapRecheckBlock = "keep-20 swap failed its permit-time re-check; the swap lane halts"
	// nasCleanupDaySwapRetryBlock: the swap's permit-time re-check could not
	// complete (a database, network or R2 read failed). Nothing is permitted or
	// recorded; the unit stays pending and retries.
	nasCleanupDaySwapRetryBlock = "keep-20 swap permit-time re-check did not complete; retry"
	// nasCleanupDaySwapSkipMax bounds the swap units one permit request skips
	// (each a few indexed reads under the lane lock).
	nasCleanupDaySwapSkipMax = 500
)

type nasCleanupDayOutcome string

const (
	nasCleanupDayDeleted nasCleanupDayOutcome = "deleted"
	nasCleanupDayPartial nasCleanupDayOutcome = "partial"
	nasCleanupDayRefused nasCleanupDayOutcome = "refused"
)

var cleanupFolderStreams = sync.OnceValues(func() (map[string]int64, error) {
	if cleanupSHA(cleanupFolderStreamsJSON) != cleanupFolderStreamsSHA {
		return nil, errors.New("reviewed folder map hash differs")
	}
	var folders map[string]int64
	if err := json.Unmarshal(cleanupFolderStreamsJSON, &folders); err != nil || len(folders) == 0 {
		return nil, errors.New("invalid reviewed folder map")
	}
	policy, err := cleanupEmbeddedPolicy()
	if err != nil {
		return nil, err
	}
	for key, stream := range folders {
		if _, ok := policy.Streams[stream]; key == "" || !ok {
			return nil, errors.New("reviewed folder map names an unpinned stream")
		}
	}
	return folders, nil
})

// cleanupFolderKey mirrors the NAS client's cleanup_folder_key for raw paths.
func cleanupFolderKey(dir string) string {
	parts := strings.Split(dir, "/")
	switch {
	case parts[0] == "joined":
		return ""
	case parts[0] == "recordings":
		if len(parts) < 2 {
			return ""
		}
		return "recordings/" + parts[1]
	default:
		return parts[0]
	}
}

const (
	cleanupDayMonthRe   = `January|February|March|April|May|June|July|August|September|October|November|December`
	cleanupDayWeekdayRe = `Sunday|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday`
)

var (
	cleanupDayPlazaDir  = regexp.MustCompile(`^(?:[^/]+/)+(` + cleanupDayMonthRe + `)/(0[1-9]|[12][0-9]|3[01])-(` + cleanupDayWeekdayRe + `)$`)
	cleanupDayFlatDir   = regexp.MustCompile(`^(?:[^/]+/)+[1-9][0-9]*/(continuous|[1-9][0-9]*)$`)
	cleanupDayPlazaFile = regexp.MustCompile(`^[^/]*_(20[0-9]{2})_(` + cleanupDayMonthRe + `)_W([1-6])_(` + cleanupDayWeekdayRe + `)_hour_(?:[0-9]{2}|[0-9]{6})\.mp4$`)
	cleanupDaySeconds   = regexp.MustCompile(`^([1-9][0-9]{9})\.mp4$`)
	cleanupDayMillis    = regexp.MustCompile(`^([1-9][0-9]{12})\.mp4$`)
)

func cleanupDayMonth(name string) time.Month {
	for m := time.January; m <= time.December; m++ {
		if m.String() == name {
			return m
		}
	}
	return 0
}

// cleanupDayFileDate is the local date a raw media name in dir names, or false.
// The NAS client and the preparer implement the same rule.
func cleanupDayFileDate(dir, name string, loc *time.Location) (time.Time, bool) {
	if m := cleanupDayPlazaDir.FindStringSubmatch(dir); m != nil {
		file := cleanupDayPlazaFile
		if cleanupDayCollatedDir.MatchString(dir) {
			file = cleanupDayCollatedFile
		}
		f := file.FindStringSubmatch(name)
		if f == nil || f[2] != m[1] || f[4] != m[3] {
			return time.Time{}, false
		}
		year, _ := strconv.Atoi(f[1])
		day, _ := strconv.Atoi(m[2])
		week, _ := strconv.Atoi(f[3])
		d := time.Date(year, cleanupDayMonth(m[1]), day, 0, 0, 0, 0, time.UTC)
		if d.Day() != day || d.Weekday().String() != m[3] || (day-1)/7+1 != week {
			return time.Time{}, false
		}
		return d, true
	}
	m := cleanupDayFlatDir.FindStringSubmatch(dir)
	if m == nil {
		return time.Time{}, false
	}
	var at time.Time
	if m[1] == "continuous" {
		f := cleanupDaySeconds.FindStringSubmatch(name)
		if f == nil {
			return time.Time{}, false
		}
		seconds, _ := strconv.ParseInt(f[1], 10, 64)
		at = time.Unix(seconds, 0)
	} else {
		f := cleanupDayMillis.FindStringSubmatch(name)
		if f == nil {
			return time.Time{}, false
		}
		millis, _ := strconv.ParseInt(f[1], 10, 64)
		at = time.UnixMilli(millis)
	}
	local := at.In(loc)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC), true
}

// cleanupDayOutside is true when the whole local day lies outside the window
// with a full guard day between them on either side. The guard band covers a
// clip that crosses midnight and any difference between naming and canonical
// timezones. first and last are the local dates of the window's first and
// final instants.
func cleanupDayOutside(w cleanupKeepWindow, day time.Time) bool {
	loc, err := time.LoadLocation(w.Timezone)
	if err != nil {
		return false
	}
	start, end := w.start.In(loc), w.end.Add(-time.Microsecond).In(loc)
	first := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, time.UTC)
	last := time.Date(end.Year(), end.Month(), end.Day(), 0, 0, 0, 0, time.UTC)
	return !day.After(first.AddDate(0, 0, -2)) || !day.Before(last.AddDate(0, 0, 2))
}

// cleanupDaySwap reports a raw unit inside or adjacent to the stream's live
// keep window. Owner (Deniz, Dec 1): keep-20 on the NAS should be stitched, "we
// dont need both". Such a unit is admissible only as a names-mode swap: every
// named raw clip has a stitched (collated) copy verifiably on the NAS, and the
// permit lists those outputs as its covers. Collated days are never swaps.
func cleanupDaySwap(w cleanupKeepWindow, u nasCleanupDayUnit) bool {
	day, err := time.Parse(time.DateOnly, u.LocalDate)
	return err == nil && !cleanupDayCollatedDir.MatchString(u.RelativeDir) && !cleanupDayOutside(w, day)
}

// nasCleanupDayCover is one stitched output a swap permit requires on the NAS,
// at its exact size, before the client unlinks any named raw clip.
type nasCleanupDayCover struct {
	RelativePath string `json:"relative_path"`
	SizeBytes    int64  `json:"size_bytes"`
}

// cleanupDaySwapCovers returns the deduplicated stitched outputs that cover the
// clips, ordered by path, or refuses when any clip has none. Coverage is
// nas_cleanup_day_swap_covers (0303, 0306): a collated output whose
// source_clip_ids name the clip, present on the NAS at its exact path and size
// (a joined ACK or a verified delivery receipt) and never removed by cleanup. A
// delivery hold keeps an output on the NAS, so a held output covers too.
//
// The same statement refuses when any dated clip is held by the swap predicate
// (nas_cleanup_day_swap_clip_held, 0306), whose source-hold waiver requires
// every stitched copy on the NAS: one statement is one snapshot, so the covers
// the permit carries are the copies that waiver saw.
func cleanupDaySwapCovers(ctx context.Context, q cleanupDayQuerier, dated, clips []int64, keepEverything bool) ([]nasCleanupDayCover, error) {
	rows, err := q.Query(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($1::bigint[]) id WHERE nas_cleanup_day_swap_clip_held(id,$3)),
 c.id,v.relative_path,v.size_bytes FROM unnest($2::bigint[]) c(id)
 LEFT JOIN nas_cleanup_day_swap_covers($2::bigint[]) v ON v.clip_id=c.id ORDER BY v.relative_path,c.id`, dated, clips, keepEverything)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var covers []nasCleanupDayCover
	var uncovered []int64
	for rows.Next() {
		var held bool
		var clip int64
		var rel *string
		var size *int64
		if err := rows.Scan(&held, &clip, &rel, &size); err != nil {
			return nil, err
		}
		if held {
			return nil, errors.New("catalogued clip is held")
		}
		switch {
		case rel == nil || size == nil:
			uncovered = append(uncovered, clip)
		case len(covers) == 0 || covers[len(covers)-1].RelativePath != *rel:
			covers = append(covers, nasCleanupDayCover{RelativePath: *rel, SizeBytes: *size})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(uncovered) > 0 {
		return nil, fmt.Errorf("%s: clips %s", nasCleanupDaySwapUncoveredBlock, nasCleanupClipIDs(uncovered))
	}
	return covers, nil
}

// cleanupDayAuthorityWindow resolves one stream's keep window from the live
// ledger authority (0290): the served generation's Best-14 days plus three local
// days on each end. found=false means the authority does not name the stream, so
// the lane keeps every one of its days. The keep-everything pin is the stream's
// identity and comes from the same row.
func cleanupDayAuthorityWindow(ctx context.Context, q cleanupDayQuerier, stream int64) (cleanupKeepWindow, bool, error) {
	w, found, err := Keep20DayWindowOf(ctx, q, stream)
	if err != nil || !found {
		return cleanupKeepWindow{}, false, err
	}
	return cleanupKeepWindow{StreamID: stream, Timezone: w.Timezone, KeepEverything: w.KeepEverything,
		start: w.Start, end: w.End}, true, nil
}

type nasCleanupDayUnit struct {
	RelativeDir string `json:"relative_dir"`
	LocalDate   string `json:"local_date"`
	StreamID    int64  `json:"stream_id"`
	Files       int64  `json:"files"`
	Bytes       int64  `json:"bytes"`
	// Names lists a Keep Everything unit's media files, ascending by name; any
	// other unit lists none.
	Names []nasCleanupDayName `json:"names,omitempty"`
}

// nasCleanupDayName is one media file of a Keep Everything unit, chosen by the
// preparer because R2 lists its counterpart with the catalogued size.
type nasCleanupDayName struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"size_bytes"`
}

// cleanupDayDigest binds the ordered units to the policy. The preparer and
// runner compute the same line format (paths never contain a newline). A KE
// unit's names follow its unit line; other units keep their earlier digest.
func cleanupDayDigest(units []nasCleanupDayUnit) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\npolicy %s\n", nasCleanupDayDigestTag, cleanupPolicySHA)
	for _, u := range units {
		fmt.Fprintf(&b, "unit %d %s %d %d %s\n", u.StreamID, u.LocalDate, u.Files, u.Bytes, u.RelativeDir)
		for _, n := range u.Names {
			fmt.Fprintf(&b, "name %d %s\n", n.SizeBytes, n.Name)
		}
	}
	return cleanupSHA([]byte(b.String()))
}

// cleanupDayNamesValid: a unit's names are distinct media of the unit's date in
// ascending order, totalling the unit.
func cleanupDayNamesValid(u nasCleanupDayUnit, day time.Time, loc *time.Location) error {
	var bytes int64
	for i, n := range u.Names {
		if named, ok := cleanupDayFileDate(u.RelativeDir, n.Name, loc); !ok || !named.Equal(day) || n.SizeBytes <= 0 ||
			(i > 0 && n.Name <= u.Names[i-1].Name) {
			return errors.New("names must be ascending media of the unit's date with sizes")
		}
		bytes += n.SizeBytes
	}
	if int64(len(u.Names)) != u.Files || bytes != u.Bytes {
		return errors.New("names differ from the unit totals")
	}
	return nil
}

// cleanupDayStatic checks everything a unit's own identity decides. A unit's
// names follow its permit mode: a directory-mode plaza unit names none (the
// permit covers that date in the directory), a names-mode unit lists its exact
// media.
func cleanupDayStatic(ctx context.Context, q cleanupDayQuerier, u nasCleanupDayUnit) (cleanupKeepWindow, time.Time, *time.Location, error) {
	folders, err := cleanupFolderStreams()
	if err != nil {
		return cleanupKeepWindow{}, time.Time{}, nil, err
	}
	if !validCleanupPath(u.RelativeDir) || (!cleanupDayPlazaDir.MatchString(u.RelativeDir) && !cleanupDayFlatDir.MatchString(u.RelativeDir)) {
		return cleanupKeepWindow{}, time.Time{}, nil, errors.New("directory is not a dated raw NAS layout")
	}
	if stream, ok := folders[cleanupDayFolderOf(u.RelativeDir)]; !ok || stream != u.StreamID {
		return cleanupKeepWindow{}, time.Time{}, nil, errors.New("reviewed folder map does not assign this directory to the stream")
	}
	// The window is the live ledger's, never an embedded pin: a stream the
	// served ledger does not name has no window at all, so its day stays.
	w, found, err := cleanupDayAuthorityWindow(ctx, q, u.StreamID)
	if err != nil {
		return cleanupKeepWindow{}, time.Time{}, nil, err
	}
	if !found {
		return cleanupKeepWindow{}, time.Time{}, nil, errors.New(nasCleanupDayWindowUnknownBlock)
	}
	day, err := time.Parse(time.DateOnly, u.LocalDate)
	if err != nil || day.Year() < 2020 || day.Year() >= 2028 {
		return cleanupKeepWindow{}, time.Time{}, nil, errors.New("invalid local date")
	}
	if m := cleanupDayPlazaDir.FindStringSubmatch(u.RelativeDir); m != nil {
		if dd, _ := strconv.Atoi(m[2]); day.Month().String() != m[1] || day.Day() != dd || day.Weekday().String() != m[3] {
			return cleanupKeepWindow{}, time.Time{}, nil, errors.New("directory does not name the local date")
		}
	}
	// Inside the window only a keep-20 swap naming its raw clips is admissible.
	if !cleanupDayOutside(w, day) && (!cleanupDaySwap(w, u) || len(u.Names) == 0) {
		return cleanupKeepWindow{}, time.Time{}, nil, errors.New("day is inside or adjacent to the live keep window")
	}
	if dir := cleanupDayModeOf(w, u) == nasCleanupDayDir; dir == (len(u.Names) > 0) {
		return cleanupKeepWindow{}, time.Time{}, nil, errors.New("a directory-mode unit names none; a names-mode unit names its exact media")
	}
	loc, err := time.LoadLocation(w.Timezone)
	if err == nil && len(u.Names) > 0 {
		err = cleanupDayNamesValid(u, day, loc)
	}
	return w, day, loc, err
}

type cleanupDayQuerier interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Every catalogued clip directly in the directory ($1; $2 its LIKE pattern),
// of any stream and at any time: Go refuses another stream's clip and checks exactly those whose name
// names the unit's date, whatever their catalogued times. The held check runs
// afterwards on those clips only: a flat recordings/<id>/continuous directory
// holds every day of the recording, and evaluating it per directory clip made
// a 13-unit enable take ~130 s.
const cleanupDayUnitSQL = `SELECT c.id,c.display_path,c.clip_start_at,c.clip_end_at,r.stream_id,
 coalesce(f.size_bytes,-1),
 CASE WHEN nas_cleanup_day_receipted_absent(13,f.sidecar_relative_path,f.sidecar_size_bytes,f.verified_at)
  THEN NULL ELSE f.sidecar_relative_path END,f.sidecar_size_bytes,c.size_bytes
 FROM recordings r JOIN recording_clips c ON c.recording_id=r.id
 LEFT JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id AND f.state='present' AND f.relative_path=c.display_path
  AND NOT nas_cleanup_day_receipted_absent(13,c.display_path,f.size_bytes,f.verified_at)
 WHERE r.account_id=47 AND c.display_path LIKE $2 AND strpos(substr(c.display_path,length($1)+2),'/')=0
 ORDER BY c.display_path`

// cleanupDayDirPattern is the left-anchored LIKE pattern for the directory's
// entries, sargable on recording_clips_display_path_pattern (0248).
var cleanupDayDirPattern = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// nasCleanupDayMode is how a permit names what the NAS client may unlink.
type nasCleanupDayMode string

const (
	// nasCleanupDayNames: a flat recordings/<id>/{continuous,<job>} directory
	// holds every day of its recording, so the permit lists the exact inventory
	// entries (name and size) and the client unlinks only those.
	nasCleanupDayNames nasCleanupDayMode = "names"
	// nasCleanupDayDir: a plaza <folder>/<Month>/<DD-Weekday> directory holds
	// one day of one stream, so the permit covers every media file and sidecar
	// of that date in it, catalogued or not. The NAS client requires this mode
	// for a non-Keep-Everything plaza day.
	nasCleanupDayDir nasCleanupDayMode = "dir"
)

// cleanupDayModeOf mirrors the NAS client's cleanup_day_refusal: a
// non-Keep-Everything plaza day directory outside the keep window is a
// directory-mode permit, every other unit (flat recordings/<id> directories,
// Keep Everything units, collated days and keep-20 swaps) is an exact-names
// permit. Issuing the other mode makes the client refuse. The keep-everything
// pin and the window come from the same authority row.
func cleanupDayModeOf(w cleanupKeepWindow, u nasCleanupDayUnit) nasCleanupDayMode {
	if !w.KeepEverything && cleanupDayPlazaDir.MatchString(u.RelativeDir) && !cleanupDayCollatedDir.MatchString(u.RelativeDir) && !cleanupDaySwap(w, u) {
		return nasCleanupDayDir
	}
	return nasCleanupDayNames
}

// cleanupDayModeOfStream is a historical unit's mode without a live window read
// (status aggregation). Outside a swap, a mode is a function of the layout and
// the stream's keep-everything identity, so the frozen pin answers it. A keep-20
// swap is the one names unit of a non-Keep-Everything plaza day, and only the
// swap-day release is ever permitted one, so its receipts name that release.
func cleanupDayModeOfStream(stream int64, u nasCleanupDayStatusUnit) nasCleanupDayMode {
	swap := len(u.Names) > 0 && slices.ContainsFunc(u.Receipts, func(rc nasCleanupDayReceipt) bool { return slices.Contains(nasSwapDayVersions, rc.ClientVersion) })
	if !swap && !cleanupEmbeddedPolicyWindow(stream).KeepEverything && cleanupDayPlazaDir.MatchString(u.RelativeDir) && !cleanupDayCollatedDir.MatchString(u.RelativeDir) {
		return nasCleanupDayDir
	}
	return nasCleanupDayNames
}

// nasCleanupDayEntry is one inventoried file of the unit: a media file or the
// sidecar beside it, by its name in the directory and exact size.
type nasCleanupDayEntry struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"size_bytes"`
	Sidecar   bool   `json:"sidecar"`
}

// JSON's zero values are not evidence: require every field of an exact entry.
func (e *nasCleanupDayEntry) UnmarshalJSON(raw []byte) error {
	var v struct {
		Name      *string `json:"name"`
		SizeBytes *int64  `json:"size_bytes"`
		Sidecar   *bool   `json:"sidecar"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		return err
	}
	if v.Name == nil || v.SizeBytes == nil || v.Sidecar == nil {
		return errors.New("exact day entry fields required")
	}
	*e = nasCleanupDayEntry{Name: *v.Name, SizeBytes: *v.SizeBytes, Sidecar: *v.Sidecar}
	return nil
}

// cleanupDayMedia totals the media (not sidecar) entries.
func cleanupDayMedia(entries []nasCleanupDayEntry) (files, bytes int64) {
	for _, e := range entries {
		if !e.Sidecar {
			files++
			bytes += e.SizeBytes
		}
	}
	return files, bytes
}

// nasCleanupDayInventoryMedia is the freshest completed read-only stream-day NAS
// inventory of one directory-day: its media files by name and size, and when
// that scan completed.
type nasCleanupDayInventoryMedia struct {
	CompletedAt time.Time
	Media       map[string]int64
}

// cleanupDayInventory reads the read-only stream-day inventory (0272) of this
// directory-day for the unit's stream, from
// nas_day_inventory_units/nas_day_inventory_files. The scan is the client's own
// listing of the raw day directories, so it names every media file that is
// physically there, catalogued or not. The newest completed scan that covered
// this directory wins; a day with no such scan falls back to its newest one, so
// an empty inventory is refused as a mismatch rather than as missing. Nothing is
// returned only when the day was never inventoried.
func cleanupDayInventory(ctx context.Context, q cleanupDayQuerier, u nasCleanupDayUnit) (*nasCleanupDayInventoryMedia, error) {
	var unitID int64
	var completed time.Time
	err := q.QueryRow(ctx, `SELECT ub.id,ub.completed_at FROM nas_day_inventory_units ub
 WHERE ub.connection_id=13 AND ub.state='completed' AND ub.completed_at IS NOT NULL AND ub.local_date=$1::date
  AND EXISTS(SELECT 1 FROM recordings r WHERE r.id=ub.recording_id AND r.stream_id=$2)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units d
    WHERE d.state='accounted' AND d.stream_id=$2 AND d.local_date=$1::date AND d.relative_dir=$3
      AND (ub.leased_at IS NULL OR d.updated_at>=ub.leased_at))
 ORDER BY EXISTS(SELECT 1 FROM nas_day_inventory_files f WHERE f.unit_id=ub.id AND f.kind='raw'
   AND left(f.relative_path,length($3)+1)=$3||'/') DESC, ub.completed_at DESC, ub.id DESC
 LIMIT 1`, u.LocalDate, u.StreamID, u.RelativeDir).Scan(&unitID, &completed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rows, err := q.Query(ctx, `SELECT f.relative_path,f.size_bytes FROM nas_day_inventory_files f
 WHERE f.unit_id=$1 AND f.kind='raw' AND left(f.relative_path,length($2)+1)=$2||'/'
  AND strpos(substr(f.relative_path,length($2)+2),'/')=0`, unitID, u.RelativeDir)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	media := map[string]int64{}
	for rows.Next() {
		var p string
		var size int64
		if err := rows.Scan(&p, &size); err != nil {
			return nil, err
		}
		media[path.Base(p)] = size
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &nasCleanupDayInventoryMedia{CompletedAt: completed, Media: media}, nil
}

// cleanupDayInventoryExact requires a completed stream-day inventory of this
// directory-day, observed within nasCleanupDayInventoryMaxAge, whose media files
// are exactly the media a directory-mode permit would unlink: same names, same
// sizes, same totals. Each sidecar is its media's own `<media>.stoarama.json`, so
// an inventory of the media is an inventory of the day's sidecars too; it never
// widens or narrows what the permit covers. The unit's declared totals must be
// those of the inventory, so the pilot is charged the bytes the scan observed.
func cleanupDayInventoryExact(inv *nasCleanupDayInventoryMedia, entries []nasCleanupDayEntry, declaredFiles, declaredBytes int64, now time.Time) error {
	if inv == nil {
		return fmt.Errorf("%s: no completed inventory of the directory-day", nasCleanupDayInventoryBlock)
	}
	if age := now.Sub(inv.CompletedAt); age < -cleanupDayPermitMargin || age > nasCleanupDayInventoryMaxAge {
		return fmt.Errorf("%s: the inventory completed at %s, more than %s ago", nasCleanupDayInventoryBlock,
			inv.CompletedAt.UTC().Format(time.RFC3339), nasCleanupDayInventoryMaxAge)
	}
	media := map[string]int64{}
	var files, bytes int64
	for _, e := range entries {
		if e.Sidecar {
			continue
		}
		if _, dup := media[e.Name]; dup {
			return fmt.Errorf("%s: the unit names %s twice", nasCleanupDayInventoryBlock, e.Name)
		}
		media[e.Name] = e.SizeBytes
		files++
		bytes += e.SizeBytes
	}
	if files != declaredFiles || bytes != declaredBytes {
		return fmt.Errorf("%s: the unit covers %d media, %d bytes but declares %d, %d", nasCleanupDayInventoryBlock,
			files, bytes, declaredFiles, declaredBytes)
	}
	var invFiles, invBytes int64
	for _, size := range inv.Media {
		invFiles++
		invBytes += size
	}
	if invFiles != files || invBytes != bytes {
		return fmt.Errorf("%s: the inventory has %d media, %d bytes; the unit covers %d, %d", nasCleanupDayInventoryBlock,
			invFiles, invBytes, files, bytes)
	}
	for name, size := range inv.Media {
		if got, ok := media[name]; !ok || got != size {
			return fmt.Errorf("%s: the inventory holds %s at %d bytes; the unit covers it as %d", nasCleanupDayInventoryBlock,
				name, size, got)
		}
	}
	return nil
}

// cleanupDayInventoryCheck is the directory-mode gate: a directory-mode permit
// covers every dated media file of a plaza day directory, so a fresh exact
// read-only stream-day inventory (0272) of that same directory-day must exist
// and hold exactly the media the unit declares. A names-mode unit deletes only
// the files it names, so it needs no inventory.
func cleanupDayInventoryCheck(ctx context.Context, q cleanupDayQuerier, w cleanupKeepWindow, u nasCleanupDayUnit, entries []nasCleanupDayEntry) error {
	if cleanupDayModeOf(w, u) != nasCleanupDayDir {
		return nil
	}
	inv, err := cleanupDayInventory(ctx, q, u)
	if err != nil {
		return err
	}
	return cleanupDayInventoryExact(inv, entries, u.Files, u.Bytes, time.Now())
}

// cleanupDayCheck returns the unit's inventoried NAS media and sidecars, or
// why the whole directory-day must stay. A names-mode unit (a flat directory,
// or a Keep Everything unit) returns only the named media whose NAS size is the
// named size; its other files stay on the NAS. A directory-mode unit (non-Keep-
// Everything plaza) returns every media and sidecar of that date in it: the
// permit covers the directory-day.
//
// A Keep Everything unit's survivor is not the raw's own R2 object: the owner's
// rule is "keep everything stitched (on r2)" and "stitched copy is enough". The
// server proves every NAS-present clip of the day is covered by a stitched
// output of the latest completed survivor load (0286), and HEADs each covering
// output live, before any KE unit is admitted, enabled or permitted.
//
// A non-Keep-Everything unit's GSS sources are decided by proof, never by the
// conservative SQL predicate: a clip that sources a live or rollback stitched
// output is held unless every such output is proven present in R2. A proof with
// an empty Phase writes no receipt (the pre-filter the preparer and runner ask
// for); the server's own checks name their phase and receipt every verdict.
func cleanupDayCheck(ctx context.Context, q cleanupDayQuerier, u nasCleanupDayUnit, store *r2.Client, proof cleanupDayGSSProof) ([]nasCleanupDayEntry, []nasCleanupDayCover, error) {
	w, day, loc, err := cleanupDayStatic(ctx, q, u)
	if err != nil {
		return nil, nil, err
	}
	// A day inside the stream's own Best-14 days is the keep window's seed, so
	// it is already inside the window above; the ledger refusal stays as an
	// independent second read of the same authority for KE and non-KE units. A
	// keep-20 swap lies inside the window by definition: its named raw clips
	// leave only against stitched copies on the NAS.
	swap := cleanupDaySwap(w, u)
	if !swap {
		if err := cleanupDayBest14(ctx, q, u.StreamID, u.LocalDate); err != nil {
			return nil, nil, err
		}
	}
	var held bool
	if err := q.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM nas_media_keep20_epoch WHERE connection_id=13) OR nas_cleanup_day_dir_held($1,$2)`, u.RelativeDir, w.KeepEverything).Scan(&held); err != nil {
		return nil, nil, err
	}
	if held {
		return nil, nil, errors.New("keep20 epoch inactive or delivery path hold in directory")
	}
	if cleanupDayCollatedDir.MatchString(u.RelativeDir) {
		entries, err := cleanupDayCollatedCheck(ctx, q, u, w, day, loc, store)
		return entries, nil, err
	}
	named := map[string]int64{}
	for _, n := range u.Names {
		named[n.Name] = n.SizeBytes
	}
	rows, err := q.Query(ctx, cleanupDayUnitSQL, u.RelativeDir, cleanupDayDirPattern.Replace(u.RelativeDir)+"/%")
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	type present struct {
		id         int64
		media      nasCleanupDayEntry
		catalogued int64
		sidecar    *nasCleanupDayEntry
	}
	var files []present
	var dated []int64
	// A swap's catalogued rows per approved name, whatever their NAS inventory
	// state: a name two catalogued clips share is ambiguous and never leaves.
	nameRows := map[string]int{}
	for rows.Next() {
		var id int64
		var p string
		var a, b *time.Time
		var stream *int64
		var size, catalogued int64
		var sidecarPath *string
		var sidecarSize *int64
		if err := rows.Scan(&id, &p, &a, &b, &stream, &size, &sidecarPath, &sidecarSize, &catalogued); err != nil {
			return nil, nil, err
		}
		if stream == nil || *stream != u.StreamID {
			return nil, nil, errors.New("catalogued clip in the directory belongs to another stream")
		}
		date, ok := cleanupDayFileDate(u.RelativeDir, path.Base(p), loc)
		if !ok {
			return nil, nil, errors.New("catalogued clip name does not name a local date")
		}
		if !date.Equal(day) {
			continue
		}
		// A swap concerns only its named clips: every other clip of the day
		// stays on the NAS, whatever its holds.
		if _, ok := named[path.Base(p)]; swap && !ok {
			continue
		}
		nameRows[path.Base(p)]++
		if a == nil || b == nil || !b.After(*a) || !swap && a.Before(w.end) && b.After(w.start) {
			return nil, nil, errors.New("catalogued clip intersects the pinned keep window")
		}
		dated = append(dated, id)
		if size >= 0 {
			f := present{id: id, media: nasCleanupDayEntry{Name: path.Base(p), SizeBytes: size}, catalogued: catalogued}
			if sidecarPath != nil && sidecarSize != nil && *sidecarPath == p+".stoarama.json" {
				f.sidecar = &nasCleanupDayEntry{Name: path.Base(*sidecarPath), SizeBytes: *sidecarSize, Sidecar: true}
			}
			files = append(files, f)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(files) == 0 {
		return nil, nil, errors.New("no catalogued NAS media in the directory-day")
	}
	// Every 0261 refusal except the GSS hold: incident, delivery source and
	// delivery path holds, and a live R2 counterpart for Keep Everything. A
	// keep-20 swap reads its own predicate (0306) in the statement that reads
	// its covers (cleanupDaySwapCovers): a GSS or delivery source hold leaves
	// only while every stitched copy of the clip stays on the NAS.
	if !swap {
		// A scoped KE day cannot gain authority over an extra, unapproved
		// NAS-present clip just because its neighbours' source holds were
		// waived. The dated set includes clips not named by the plan.
		presentIDs := make([]int64, 0, len(files))
		for _, f := range files {
			presentIDs = append(presentIDs, f.id)
		}
		var scoped, outsideScope bool
		if err := q.QueryRow(ctx, `SELECT CASE WHEN $2 THEN EXISTS(SELECT 1 FROM nas_cleanup_day_ke_clips_held($1::bigint[]))
 ELSE EXISTS(SELECT 1 FROM unnest($1::bigint[]) id WHERE nas_cleanup_day_clip_held_base(id,false)) END,
 $2 AND EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope WHERE clip_id=ANY($1::bigint[])),
 $2 AND NOT nas_cleanup_ke_source_scope_day_ok($1,$3)`, dated, w.KeepEverything, presentIDs).Scan(&held, &scoped, &outsideScope); err != nil {
			return nil, nil, err
		}
		if held {
			return nil, nil, errors.New("catalogued clip is held")
		}
		if outsideScope {
			return nil, nil, errors.New("scoped KE day contains NAS media outside the approved roster")
		}
		if scoped {
			for _, f := range files {
				if f.media.SizeBytes != f.catalogued || nameRows[f.media.Name] != 1 {
					return nil, nil, errors.New("scoped KE day has a resized or ambiguous NAS clip")
				}
			}
		}
	}
	if !w.KeepEverything && !swap {
		gssHeld, err := cleanupDayGSSHeld(ctx, q, store, dated, proof)
		if err != nil {
			return nil, nil, err
		}
		if len(gssHeld) > 0 {
			return nil, nil, fmt.Errorf("%s: clips %s", nasCleanupDayGSSBlock, nasCleanupClipIDs(gssHeld))
		}
	}
	// A directory-mode permit covers the whole directory-day; a names-mode
	// permit covers only the inventoried files it names, at the inventoried size.
	dirMode := cleanupDayModeOf(w, u) == nasCleanupDayDir
	keep := func(f present) bool {
		if dirMode {
			return true
		}
		size, ok := named[f.media.Name]
		return ok && size == f.media.SizeBytes
	}
	// A Keep Everything unit needs a live stitched survivor (0286), or for
	// an ordinary outside-window unit an approved exact raw reservation (0320).
	// Every NAS-present
	// clip of the day - named or not - needs one; an uncovered or unproven clip
	// refuses the whole unit, because the owner's rule is "unknown = keep". It
	// runs last, after every check the catalogue and the NAS decide, so an
	// unanswered HEAD (a retry) never hides a mismatch those checks would find.
	keSurvivors := func() error {
		if !w.KeepEverything {
			return nil
		}
		if store == nil {
			return fmt.Errorf("R2 unavailable for the Keep Everything survivor check: %w", errCleanupDayUnanswered)
		}
		present := make([]int64, 0, len(files))
		for _, f := range files {
			present = append(present, f.id)
		}
		keHeld, unanswered, err := cleanupDayKEHeld(ctx, q, store, present, cleanupDayKEProof{Phase: proof.Phase, PlanID: proof.PlanID, UnitID: proof.UnitID, StitchedOnly: swap, LocalDate: u.LocalDate, Attempt: proof.Attempt})
		switch {
		case err != nil:
			return err
		case unanswered:
			return fmt.Errorf("%s: clips %s: %w", nasCleanupKECoverBlock, nasCleanupClipIDs(keHeld), errCleanupDayUnanswered)
		case len(keHeld) > 0:
			return fmt.Errorf("%s: clips %s", nasCleanupKECoverBlock, nasCleanupClipIDs(keHeld))
		}
		return nil
	}
	var entries []nasCleanupDayEntry
	var kept []int64
	for _, f := range files {
		if keep(f) {
			kept = append(kept, f.id)
			entries = append(entries, f.media)
			if f.sidecar != nil {
				entries = append(entries, *f.sidecar)
			}
		}
	}
	if len(entries) == 0 {
		return nil, nil, errors.New("no named NAS media in the directory-day")
	}
	if !swap {
		if err := keSurvivors(); err != nil {
			return nil, nil, err
		}
		return entries, nil, nil
	}
	// A swap deletes exactly its approved names: each name approved once, the
	// path of exactly one catalogued clip (whatever the inventory says of any
	// other), and that clip present at its named size, which is its catalogued
	// size. Any name missing, resized, ambiguous or not the catalogued clip
	// refuses the whole unit; at permit time that is the first-mismatch halt.
	onNAS := map[string]bool{}
	for _, f := range files {
		if size, ok := named[f.media.Name]; ok {
			if size != f.media.SizeBytes || size != f.catalogued {
				return nil, nil, errors.New(nasCleanupDaySwapNamesBlock)
			}
			onNAS[f.media.Name] = true
		}
	}
	if len(named) != len(u.Names) || len(onNAS) != len(named) || len(nameRows) != len(named) ||
		slices.ContainsFunc(slices.Collect(maps.Values(nameRows)), func(n int) bool { return n != 1 }) {
		return nil, nil, errors.New(nasCleanupDaySwapNamesBlock)
	}
	// A swap's named raw clips leave only against their stitched copies on the
	// NAS; the permit carries those covers for the client to check first.
	covers, err := cleanupDaySwapCovers(ctx, q, dated, kept, w.KeepEverything)
	if err != nil {
		return nil, nil, err
	}
	if err := keSurvivors(); err != nil {
		return nil, nil, err
	}
	return entries, covers, nil
}

// errCleanupDayUnanswered marks a check R2 did not answer (no store, a HEAD that
// failed or timed out): the clip stays held, but no data decided it.
var errCleanupDayUnanswered = errors.New("R2 did not answer")

// cleanupDayTransient reports a check error no data decided: a database error
// (it also aborts the permit transaction, so nothing can be recorded), a
// database or network timeout, a cancelled request, or R2 not answering. Every
// other error is a refusal the data decided. Either way nothing is permitted.
func cleanupDayTransient(err error) bool {
	var pg *pgconn.PgError
	var network net.Error
	return errors.As(err, &pg) || pgconn.Timeout(err) || errors.As(err, &network) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, errCleanupDayUnanswered)
}

// nasCleanupClipIDs names the clips of one refusal; a day unit holds a handful.
func nasCleanupClipIDs(ids []int64) string {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	parts := make([]string, len(sorted))
	for i, id := range sorted {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return strings.Join(parts, ", ")
}

var cleanupDayLabel = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,79}$`)

func (s *Server) handleServiceNASCleanupDayCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Label     string              `json:"label"`
		PolicySHA string              `json:"policy_sha256"`
		PlanSHA   string              `json:"plan_sha256"`
		Files     int64               `json:"files"`
		Bytes     int64               `json:"bytes"`
		Units     []nasCleanupDayUnit `json:"units"`
	}
	if util.DecodeJSON(r, &req) != nil || !cleanupDayLabel.MatchString(req.Label) || req.PolicySHA != cleanupPolicySHA ||
		len(req.Units) < 1 || len(req.Units) > nasCleanupDayMaxUnits || cleanupDayDigest(req.Units) != req.PlanSHA {
		util.WriteError(w, 400, "label, active policy, 1 to 1000 units and their exact digest required")
		return
	}
	seen := map[[2]string]bool{}
	var files, bytes, names int64
	for _, u := range req.Units {
		key := [2]string{u.RelativeDir, u.LocalDate}
		if seen[key] || u.Files <= 0 || u.Bytes <= 0 {
			util.WriteError(w, 400, "duplicate or empty unit")
			return
		}
		seen[key] = true
		files += u.Files
		bytes += u.Bytes
		names += int64(len(u.Names))
	}
	if names > nasCleanupDayMaxNames {
		util.WriteError(w, 400, "at most 100000 day unit names per plan")
		return
	}
	if files != req.Files || bytes != req.Bytes {
		util.WriteError(w, 400, "unit totals differ from the plan totals")
		return
	}
	ctx := r.Context()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		util.WriteError(w, 500, "day cleanup admission unavailable")
		return
	}
	defer tx.Rollback(ctx)
	if err = cleanupDayPlanLock(ctx, tx); err != nil {
		util.WriteError(w, 500, "day cleanup lane lock unavailable")
		return
	}
	// Pin the generations index in force at admission: enable and every permit
	// then require a completed roster load that still covers it.
	var gssIndex string
	loaded, err := cleanupDayGSSRoster(ctx, tx)
	if err != nil {
		util.WriteError(w, 500, "GSS delivery source roster unavailable")
		return
	}
	if !loaded {
		util.WriteError(w, 409, nasCleanupDayGSSHoldsBlock)
		return
	}
	if err = tx.QueryRow(ctx, `SELECT l.generations_sha256 FROM nas_cleanup_gss_roster_loads l
	ORDER BY l.id DESC LIMIT 1`).Scan(&gssIndex); err != nil {
		util.WriteError(w, 500, "GSS delivery source roster unavailable")
		return
	}
	for n, u := range req.Units {
		// Admission writes the first receipt of each unit's GSS proof; the
		// unit row does not exist yet, so the receipt names the plan neither.
		entries, _, err := cleanupDayCheck(ctx, tx, u, s.r2, cleanupDayGSSProof{Phase: "admission"})
		if gotFiles, gotBytes := cleanupDayMedia(entries); err == nil && (gotFiles != u.Files || gotBytes != u.Bytes) {
			err = fmt.Errorf("catalogued NAS media is %d files, %d bytes", gotFiles, gotBytes)
		}
		if err != nil {
			util.WriteError(w, 409, fmt.Sprintf("unit %d (%s %s): %v", n+1, u.RelativeDir, u.LocalDate, err))
			return
		}
	}
	var id int64
	if err = tx.QueryRow(ctx, `INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 VALUES(47,13,$1,$2,$3,$4,$5,$6,$7) RETURNING id`, req.Label, cleanupPolicySHA, req.PlanSHA, len(req.Units), files, bytes, gssIndex).Scan(&id); err != nil {
		util.WriteError(w, 409, "day cleanup plan label or digest already admitted")
		return
	}
	units, _ := json.Marshal(req.Units)
	if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,names)
 SELECT $1,n,(u->>'stream_id')::bigint,u->>'relative_dir',(u->>'local_date')::date,(u->>'files')::bigint,(u->>'bytes')::bigint,u->'names'
 FROM jsonb_array_elements($2::jsonb) WITH ORDINALITY x(u,n)`, id, string(units)); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			util.WriteError(w, 409, "a directory-day is already in a live day cleanup plan")
		} else {
			util.WriteError(w, 500, "day cleanup unit admission failed")
		}
		return
	}
	if err = tx.Commit(ctx); err != nil {
		util.WriteError(w, 500, "day cleanup admission failed")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"id": id, "label": req.Label, "plan_sha256": req.PlanSHA, "units": len(req.Units),
		"files": files, "bytes": bytes, "mode": "dry_run", "deletion_enabled": false})
}

func (s *Server) handleServiceNASCleanupDayStatus(w http.ResponseWriter, r *http.Request) {
	id, ok := parseInt64Path(w, r, "id")
	if !ok {
		return
	}
	var body []byte
	err := s.pool.QueryRow(r.Context(), `SELECT jsonb_build_object('id',p.id,'label',p.label,'policy_sha256',p.policy_sha256,
 'plan_sha256',p.plan_sha256,'mode',p.mode,'approval_reason',p.approval_reason,'approved_until',p.approved_until,
 'files',p.files,'bytes',p.bytes,
 'units',(SELECT coalesce(jsonb_agg(jsonb_build_object('unit_id',u.id,'ordinal',u.ordinal,'stream_id',u.stream_id,
   'relative_dir',u.relative_dir,'local_date',u.local_date::text,'files',u.files,'bytes',u.bytes,'names',u.names,'dropped_names',u.dropped_names,'state',u.state,
   'attempt',u.attempt,'permit_live',u.state='permitted' AND u.permit_expires_at>clock_timestamp(),
   'refusal',u.refusal,'receipts',u.receipts) ORDER BY u.ordinal),'[]') FROM nas_cleanup_day_units u WHERE u.plan_id=p.id))
 FROM nas_cleanup_day_plans p WHERE p.id=$1 AND p.account_id=47 AND p.connection_id=13`, id).Scan(&body)
	if errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, 404, "day cleanup plan not found")
		return
	}
	if err != nil {
		util.WriteError(w, 500, "day cleanup plan unavailable")
		return
	}
	var out map[string]any
	var plan struct {
		Units []nasCleanupDayStatusUnit `json:"units"`
	}
	if json.Unmarshal(body, &out) != nil || json.Unmarshal(body, &plan) != nil {
		util.WriteError(w, 500, "day cleanup plan unavailable")
		return
	}
	out["deleted_media_files"], out["deleted_media_bytes"] = cleanupDayDeletedMedia(plan.Units)
	// The per-file master stays hard-off (#682). A day plan's own switch is its
	// unit's lane flag; the runner gates its day execution on both fields.
	out["master_deletion_enabled"] = s.cfg.NASCleanupDeletionEnabled
	out["day_deletion_enabled"] = s.cfg.NASCleanupDayNonKEEnabled
	out["ke_day_deletion_enabled"] = s.cfg.NASCleanupDayKEEnabled
	// The server's authoritative pilot balance (0280), so the runner and the
	// preparer size their selections from it instead of their own counts.
	units, bytes, err := cleanupDayPilotBalance(r.Context(), s.pool)
	if err != nil {
		util.WriteError(w, 500, "day cleanup pilot bound unavailable")
		return
	}
	out["pilot_remaining_units"], out["pilot_remaining_bytes"] = units, bytes
	util.WriteJSON(w, 200, out)
}

// handleServiceNASCleanupDayPilot is the read-only pilot balance the runner and
// the preparer size their day selections from: the server's authoritative
// remaining units and bytes (0280). It never locks or changes the bound.
func (s *Server) handleServiceNASCleanupDayPilot(w http.ResponseWriter, r *http.Request) {
	units, bytes, err := cleanupDayPilotBalance(r.Context(), s.pool)
	if err != nil {
		util.WriteError(w, 500, "day cleanup pilot bound unavailable")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"remaining_units": units, "remaining_bytes": bytes})
}

// handleServiceNASCleanupDayGSSHeld is the read-only GSS pre-filter the preparer
// and the runner plan with: for these clips, which are still GSS-held because a
// live or rollback stitched output they source is not proven present in R2. It
// applies the same live HEAD proof the server itself uses, writes no receipt
// (it is not delete authority), and never refuses a unit the server would
// release, so neither caller plans work the server will refuse. The server's own
// admission, enable and permit checks stay authoritative.
func (s *Server) handleServiceNASCleanupDayGSSHeld(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Clips []int64 `json:"clips"`
	}
	if util.DecodeJSON(r, &req) != nil || len(req.Clips) < 1 || len(req.Clips) > nasCleanupDayGSSHeldMaxClips {
		util.WriteError(w, 400, "1 to 100000 distinct clips required")
		return
	}
	seen := make(map[int64]bool, len(req.Clips))
	for _, clip := range req.Clips {
		if clip <= 0 || seen[clip] {
			util.WriteError(w, 400, "1 to 100000 distinct clips required")
			return
		}
		seen[clip] = true
	}
	verdicts, err := cleanupDayGSSVerdicts(r.Context(), s.pool, s.r2, req.Clips)
	if err != nil {
		util.WriteError(w, 500, err.Error())
		return
	}
	heldSet := map[int64]bool{}
	held := []int64{}
	for _, v := range verdicts {
		if v.held() && !heldSet[v.Clip] {
			heldSet[v.Clip] = true
			held = append(held, v.Clip)
		}
	}
	slices.Sort(held)
	released := []int64{}
	for _, clip := range req.Clips {
		if !heldSet[clip] {
			released = append(released, clip)
		}
	}
	util.WriteJSON(w, 200, map[string]any{"held": held, "released": released})
}

func (s *Server) handleServiceNASCleanupDayControl(w http.ResponseWriter, r *http.Request) {
	id, ok := parseInt64Path(w, r, "id")
	if !ok {
		return
	}
	var req struct {
		PlanSHA       string `json:"plan_sha256"`
		Mode          string `json:"mode"`
		Reason        string `json:"reason"`
		ApprovalHours int    `json:"approval_hours"`
	}
	if util.DecodeJSON(r, &req) != nil || !stitchSHA(req.PlanSHA) || strings.TrimSpace(req.Reason) == "" || len(req.Reason) > 500 ||
		(req.Mode != "enabled" && req.Mode != "paused") || (req.Mode == "enabled" && (req.ApprovalHours < 1 || req.ApprovalHours > 24)) {
		util.WriteError(w, 400, "plan digest, enabled|paused, reason and 1 to 24 approval hours required")
		return
	}
	ctx := r.Context()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		util.WriteError(w, 500, "day cleanup control unavailable")
		return
	}
	defer tx.Rollback(ctx)
	if err = cleanupDayPlanLock(ctx, tx); err != nil {
		util.WriteError(w, 500, "day cleanup lane lock unavailable")
		return
	}
	var mode string
	if err = tx.QueryRow(ctx, `SELECT mode FROM nas_cleanup_day_plans WHERE id=$1 AND plan_sha256=$2 FOR UPDATE`, id, req.PlanSHA).Scan(&mode); err != nil {
		util.WriteError(w, 409, "day cleanup plan digest differs")
		return
	}
	if req.Mode == "paused" {
		if mode != "enabled" {
			util.WriteError(w, 409, "only an enabled day cleanup plan can pause")
			return
		}
		_, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_plans SET mode='paused',approval_reason=$2,updated_at=now() WHERE id=$1`, id, req.Reason)
	} else {
		err = s.cleanupDayEnable(ctx, tx, id, mode, req.Reason, req.ApprovalHours)
	}
	if err != nil {
		util.WriteError(w, 409, err.Error())
		return
	}
	if err = tx.Commit(ctx); err != nil {
		util.WriteError(w, 500, "day cleanup control failed")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"id": id, "plan_sha256": req.PlanSHA, "mode": req.Mode})
}

// cleanupDayGSSRoster reports whether a completed roster import (0280) exists.
// An empty hold table or one row is not a roster: only a completion row proves
// every generation was loaded completely, and no day work happens without it.
func cleanupDayGSSRoster(ctx context.Context, q cleanupDayQuerier) (bool, error) {
	var loaded bool
	err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_gss_roster_loads)`).Scan(&loaded)
	return loaded, err
}

// cleanupDayGSSCovers requires the latest completed load to cover the
// generations index the plan pinned at admission. A newer, wider roster load is
// fine; a missing or narrower one refuses.
func cleanupDayGSSCovers(ctx context.Context, q cleanupDayQuerier, gssIndex string) error {
	if gssIndex == "" {
		return errors.New(nasCleanupDayGSSHoldsBlock)
	}
	var latest string
	if err := q.QueryRow(ctx, `SELECT generations_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1`).Scan(&latest); err != nil {
		return errors.New(nasCleanupDayGSSHoldsBlock)
	}
	var covers bool
	if err := q.QueryRow(ctx, `SELECT nas_cleanup_gss_index_covers($1,$2)`, gssIndex, latest).Scan(&covers); err != nil || !covers {
		return errors.New(nasCleanupDayGSSIndexBlock)
	}
	// The live public generation must be in the index the load recorded, too.
	var live string
	if err := q.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&live); err != nil {
		return errors.New(nasCleanupDayGSSIndexBlock)
	}
	if err := q.QueryRow(ctx, `SELECT nas_cleanup_gss_index_has($1,$2)`, latest, live).Scan(&covers); err != nil || !covers {
		return errors.New(nasCleanupDayGSSIndexBlock)
	}
	return nil
}

// cleanupDayOutstandingPermit reports whether any day permit is still
// outstanding: permitted, and neither receipted nor expired past its expiry
// plus the client's margin. A roster import waits for that, because a permit
// issued under the old roster may still unlink.
func cleanupDayOutstandingPermit(ctx context.Context, q cleanupDayQuerier) (bool, error) {
	var live bool
	err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_units
 WHERE state='permitted' AND permit_expires_at IS NOT NULL
  AND permit_expires_at + $1::interval > clock_timestamp())`, fmt.Sprintf("%d seconds", int(cleanupDayPermitMargin.Seconds()))).Scan(&live)
	return live, err
}

// cleanupDayPilotRemaining locks the global pilot bound FOR UPDATE and returns
// what is left of it. Enable never issues work the bound could not pay for; a
// permit charges one unit at full bytes against the same row.
func cleanupDayPilotRemaining(ctx context.Context, tx pgx.Tx) (units, bytes int64, err error) {
	var maxUnits, maxBytes, spentUnits, spentBytes int64
	if err = tx.QueryRow(ctx, `SELECT max_units,max_bytes,spent_units,spent_bytes FROM nas_cleanup_day_pilot_bounds
 WHERE singleton FOR UPDATE`).Scan(&maxUnits, &maxBytes, &spentUnits, &spentBytes); err != nil {
		return 0, 0, errors.New("day cleanup pilot bound unavailable")
	}
	return clampPilotLeft(maxUnits - spentUnits), clampPilotLeft(maxBytes - spentBytes), nil
}

// cleanupDayPilotBalance reads the same global pilot bound without locking it:
// the read-only balance the preparer and runner size their selections from.
func cleanupDayPilotBalance(ctx context.Context, q cleanupDayQuerier) (units, bytes int64, err error) {
	var maxUnits, maxBytes, spentUnits, spentBytes int64
	if err = q.QueryRow(ctx, `SELECT max_units,max_bytes,spent_units,spent_bytes FROM nas_cleanup_day_pilot_bounds
 WHERE singleton`).Scan(&maxUnits, &maxBytes, &spentUnits, &spentBytes); err != nil {
		return 0, 0, errors.New("day cleanup pilot bound unavailable")
	}
	return clampPilotLeft(maxUnits - spentUnits), clampPilotLeft(maxBytes - spentBytes), nil
}

// clampPilotLeft never reports a negative balance: spent totals may exceed a
// bound an operator lowered no further than it already stood.
func clampPilotLeft(left int64) int64 {
	if left < 0 {
		return 0
	}
	return left
}

// cleanupDaySpendPilot charges one unit at its full bytes the first time it is
// ever permitted. A resumed, partial, retired or expired unit adds nothing:
// spent totals only grow, and nothing is ever refunded.
func cleanupDaySpendPilot(ctx context.Context, tx pgx.Tx, unitID, bytes int64) error {
	leftUnits, leftBytes, err := cleanupDayPilotRemaining(ctx, tx)
	if err != nil {
		return err
	}
	var charged bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_pilot_charges WHERE unit_id=$1)`, unitID).Scan(&charged); err != nil {
		return errors.New("day cleanup pilot bound unavailable")
	}
	if charged {
		return nil
	}
	if leftUnits < 1 || leftBytes < bytes {
		return errors.New(nasCleanupDayPilotBlock)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_day_pilot_charges(unit_id,bytes) VALUES($1,$2)
 ON CONFLICT (unit_id) DO NOTHING`, unitID, bytes); err != nil {
		return errors.New("day cleanup pilot bound unavailable")
	}
	if _, err := tx.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET spent_units=spent_units+1,spent_bytes=spent_bytes+$1,
 updated_at=clock_timestamp() WHERE singleton`, bytes); err != nil {
		return errors.New("day cleanup pilot bound unavailable")
	}
	return nil
}

// nasCleanupDayKESurvivorsBlock is the refusal for a KE unit while no completed
// survivor load exists.
const nasCleanupDayKESurvivorsBlock = "Keep Everything stitched survivors are not loaded"

// cleanupDayLaneEnabled reports the lane a unit's stream belongs to and whether
// that lane's own strict switch is on. The Keep Everything lane ("NAS_CLEANUP_
// DAY_KE_ENABLED") and the non-Keep-Everything lane ("NAS_CLEANUP_DAY_NONKE_
// ENABLED") are independent: each flag gates only its own units.
func (s *Server) cleanupDayLaneEnabled(ctx context.Context, q cleanupDayQuerier, stream int64) error {
	w, found, err := cleanupDayAuthorityWindow(ctx, q, stream)
	if err != nil {
		return err
	}
	if !found {
		return errors.New(nasCleanupDayWindowUnknownBlock)
	}
	if w.KeepEverything {
		if !s.cfg.NASCleanupDayKEEnabled {
			return errors.New(nasCleanupDayKEDisabledBlock)
		}
		// A KE unit needs a completed survivor load: an empty table or one row
		// is not proof that the stitched covers were imported completely.
		var loaded bool
		if err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivor_loads)`).Scan(&loaded); err != nil {
			return errors.New("Keep Everything survivor load unavailable")
		}
		if !loaded {
			return errors.New(nasCleanupDayKESurvivorsBlock)
		}
		return nil
	}
	if !s.cfg.NASCleanupDayNonKEEnabled {
		return errors.New(nasCleanupDayNonKEBlock)
	}
	return nil
}

// cleanupDayEnable re-checks every pending unit; units that no longer qualify
// are refused, never deleted. Each unit needs its own lane's switch: a Keep
// Everything unit needs NAS_CLEANUP_DAY_KE_ENABLED and a completed survivor
// load, a non-Keep-Everything unit needs NAS_CLEANUP_DAY_NONKE_ENABLED. The 0276
// database interlock still refuses authority while maintenance is active or a
// survivor reservation exists.
func (s *Server) cleanupDayEnable(ctx context.Context, tx pgx.Tx, id int64, mode, reason string, hours int) error {
	if mode != "dry_run" && mode != "paused" {
		return errors.New("only a dry-run or paused day cleanup plan can enable")
	}
	// Shared with the loader's exclusive lock: a roster import never races an
	// enable, and a permit never runs against a half-imported roster.
	if _, err := tx.Exec(ctx, `SELECT nas_cleanup_gss_roster_lock(false)`); err != nil {
		return errors.New("GSS roster lock unavailable")
	}
	if err := cleanupMaintenanceCheck(ctx, tx); err != nil {
		return errors.New("cleanup maintenance gate unavailable or active")
	}
	var busy bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_plans WHERE mode='enabled')
 OR EXISTS(SELECT 1 FROM nas_cleanup_batches WHERE mode='enabled')
 OR EXISTS(SELECT 1 FROM nas_cleanup_day_plans WHERE mode='enabled')`).Scan(&busy); err != nil || busy {
		return errors.New("another cleanup plan is enabled")
	}
	loaded, err := cleanupDayGSSRoster(ctx, tx)
	if err != nil {
		return errors.New("GSS delivery source roster unavailable")
	}
	if !loaded {
		return errors.New(nasCleanupDayGSSHoldsBlock)
	}
	var gssIndex string
	if err = tx.QueryRow(ctx, `SELECT gss_index_sha256 FROM nas_cleanup_day_plans WHERE id=$1`, id).Scan(&gssIndex); err != nil {
		return errors.New("day cleanup plan unavailable")
	}
	if err = cleanupDayGSSCovers(ctx, tx, gssIndex); err != nil {
		return err
	}
	// The global pilot budget is locked here and on every permit, so an enable
	// never races a permit's charge, and it never advertises work the remaining
	// bound could not pay for.
	leftUnits, leftBytes, err := cleanupDayPilotRemaining(ctx, tx)
	if err != nil {
		return err
	}
	var admitted int64
	if err = tx.QueryRow(ctx, `SELECT coalesce(admitted_bytes,bytes) FROM nas_cleanup_day_plans WHERE id=$1`, id).Scan(&admitted); err != nil {
		return errors.New("day cleanup plan unavailable")
	}
	if leftUnits < 1 || leftBytes < admitted {
		return errors.New(nasCleanupDayPilotBlock)
	}
	rows, err := tx.Query(ctx, `SELECT id,stream_id,relative_dir,local_date::text,files,bytes,names FROM nas_cleanup_day_units
 WHERE plan_id=$1 AND state='pending' ORDER BY ordinal FOR UPDATE`, id)
	if err != nil {
		return err
	}
	type pending struct {
		id   int64
		unit nasCleanupDayUnit
	}
	var units []pending
	for rows.Next() {
		var p pending
		if err := rows.Scan(&p.id, &p.unit.StreamID, &p.unit.RelativeDir, &p.unit.LocalDate, &p.unit.Files, &p.unit.Bytes, &p.unit.Names); err != nil {
			rows.Close()
			return err
		}
		units = append(units, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	eligible := 0
	for _, p := range units {
		// A Keep Everything unit needs its own strict switch and a loaded
		// survivor set; a non-Keep-Everything unit needs the non-KE switch. Each
		// lane's flag gates only its own units, so one unit's lane being off
		// never refuses another's.
		if err := s.cleanupDayLaneEnabled(ctx, tx, p.unit.StreamID); err != nil {
			return err
		}
		// A directory-mode permit covers the whole directory-day, so the fresh
		// exact stream-day inventory of that day must be what the permit covers.
		entries, _, err := cleanupDayCheck(ctx, tx, p.unit, s.r2, cleanupDayGSSProof{Phase: "enable", PlanID: id, UnitID: p.id})
		if err == nil {
			var nameSize bool
			if checkErr := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts WHERE unit_id=$1 AND phase='enable' AND evidence_kind='raw_name_size')`, p.id).Scan(&nameSize); checkErr != nil {
				return errors.New("day cleanup name-size enable proof unavailable")
			}
			if files, bytes := cleanupDayMedia(entries); nameSize && (files != p.unit.Files || bytes != p.unit.Bytes) {
				return errors.New("Keep Everything name-size unit differs from its exact reviewed media")
			}
			w, _, _, werr := cleanupDayStatic(ctx, tx, p.unit)
			if werr != nil {
				err = werr
			} else {
				err = cleanupDayInventoryCheck(ctx, tx, w, p.unit, entries)
			}
		}
		if err != nil {
			if _, err := tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, p.id, err.Error()); err != nil {
				return err
			}
			continue
		}
		eligible++
	}
	if eligible == 0 {
		return errors.New("no pending unit still qualifies")
	}
	if eligible != len(units) {
		var nameSize bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts WHERE plan_id=$1 AND phase='enable' AND evidence_kind='raw_name_size')`, id).Scan(&nameSize); err != nil {
			return errors.New("day cleanup name-size plan check unavailable")
		}
		if nameSize {
			return errors.New("Keep Everything name-size plan has a refused unit; no authority granted")
		}
	}
	// The plan's admitted total is fixed at its first enable: no later permit
	// may push permitted+deleted bytes above it.
	_, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_plans SET mode='enabled',approval_reason=$2,
 approved_until=now()+$3::int*interval '1 hour',admitted_bytes=coalesce(admitted_bytes,bytes),updated_at=now() WHERE id=$1`, id, reason, hours)
	return err
}

// cleanupDayPlanLock is the first thing a day plan's admission, control or close takes, in the order a permit takes
// them: the GSS roster lock shared, then the day lane of connection 13 (every day plan's). No plan or unit row is
// locked before it, so these never invert with a permit or the KE V3 wire; 0333's trigger refuses a plan write
// without it.
func cleanupDayPlanLock(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `SELECT nas_cleanup_gss_roster_lock(false)`); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, nasCleanupDayLaneLockSQL, 13)
	return err
}

func (s *Server) handleServiceNASCleanupDayClose(w http.ResponseWriter, r *http.Request) {
	id, ok := parseInt64Path(w, r, "id")
	if !ok {
		return
	}
	var req struct {
		PlanSHA string `json:"plan_sha256"`
		Reason  string `json:"reason"`
	}
	if util.DecodeJSON(r, &req) != nil || !stitchSHA(req.PlanSHA) || strings.TrimSpace(req.Reason) == "" || len(req.Reason) > 500 {
		util.WriteError(w, 400, "plan digest and reason required")
		return
	}
	ctx := r.Context()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		util.WriteError(w, 500, "day cleanup close unavailable")
		return
	}
	defer tx.Rollback(ctx)
	if err = cleanupDayPlanLock(ctx, tx); err != nil {
		util.WriteError(w, 500, "day cleanup lane lock unavailable")
		return
	}
	var mode string
	var live bool
	if err = tx.QueryRow(ctx, `SELECT mode,EXISTS(SELECT 1 FROM nas_cleanup_day_units WHERE plan_id=p.id AND state='permitted'
 AND permit_expires_at>clock_timestamp()) FROM nas_cleanup_day_plans p WHERE id=$1 AND plan_sha256=$2 FOR UPDATE`, id, req.PlanSHA).Scan(&mode, &live); err != nil {
		util.WriteError(w, 409, "day cleanup plan digest differs")
		return
	}
	if mode == "enabled" || live {
		util.WriteError(w, 409, "pause the plan and let live permits expire before close")
		return
	}
	if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='retired',updated_at=now() WHERE plan_id=$1 AND state IN ('pending','permitted')`, id); err != nil {
		util.WriteError(w, 500, "day cleanup close failed")
		return
	}
	if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_plans SET mode='retired',approval_reason=$2,updated_at=now() WHERE id=$1`, id, req.Reason); err != nil || tx.Commit(ctx) != nil {
		util.WriteError(w, 500, "day cleanup close failed")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"id": id, "plan_sha256": req.PlanSHA, "mode": "retired"})
}

type nasCleanupDayPermit struct {
	UnitID      int64     `json:"unit_id"`
	PlanID      int64     `json:"plan_id"`
	PlanSHA     string    `json:"plan_sha256"`
	Attempt     int       `json:"attempt"`
	Token       string    `json:"permit_token"`
	ExpiresAt   time.Time `json:"permit_expires_at"`
	RelativeDir string    `json:"relative_dir"`
	LocalDate   string    `json:"local_date"`
	StreamID    int64     `json:"stream_id"`
	Timezone    string    `json:"timezone"`
	// KeepStartAt and KeepEndAt are the authoritative keep window the permit was
	// issued under, as the live served-generation ledger defines it (0290). The
	// NAS client's independent cleanup_day_refusal verifies the day against these
	// instead of its frozen pin, so the client and server agree on one window.
	// They are omitted for a client that cannot read them, in which case the
	// server only issues a permit whose live window equals that client's pin.
	KeepStartAt time.Time `json:"keep_start_at,omitzero"`
	KeepEndAt   time.Time `json:"keep_end_at,omitzero"`
	Files       int64     `json:"files"`
	Bytes       int64     `json:"bytes"`
	// Mode and Entries go only to nasCleanupDayModeVersions; Entries only in
	// names mode, or in either mode to a live-window release.
	Mode    nasCleanupDayMode    `json:"mode,omitempty"`
	Entries []nasCleanupDayEntry `json:"entries,omitempty"`
	// DroppedNames counts a Keep Everything unit's named files this permit
	// leaves on the NAS because their R2 counterpart is no longer live.
	DroppedNames int64 `json:"dropped_names"`
	// Covers goes only with a keep-20 swap, and only to nasSwapDayClientVersion:
	// the stitched outputs the client requires on the NAS at their exact size
	// before it unlinks any named raw clip.
	Covers []nasCleanupDayCover `json:"covers,omitempty"`
}

// cleanupDayConnection admits only nasCleanupDayVersions; older literals never
// receive a day permit.
func (s *Server) cleanupDayConnection(w http.ResponseWriter, r *http.Request, version string) (int64, bool) {
	if !slices.Contains(nasCleanupDayVersions, version) {
		util.WriteError(w, http.StatusConflict, "bulk NAS-only cleanup release required")
		return 0, false
	}
	return s.nasCleanupConnection(r.Context(), w, r, version)
}

func (s *Server) handleAccountNASCleanupDayPermit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClientVersion string `json:"client_version"`
	}
	if util.DecodeJSON(r, &req) != nil {
		util.WriteError(w, 400, "client version required")
		return
	}
	cid, ok := s.cleanupDayConnection(w, r, req.ClientVersion)
	if !ok {
		return
	}
	// Both day lanes are gated per unit below, each by its own switch. A permit
	// request is answered here only when neither lane could issue one.
	if !s.cfg.NASCleanupDayNonKEEnabled && !s.cfg.NASCleanupDayKEEnabled {
		util.WriteJSON(w, 200, map[string]any{"unit": nil, "reason": "day cleanup off"})
		return
	}
	ctx := r.Context()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		util.WriteError(w, 500, "day cleanup permit unavailable")
		return
	}
	defer tx.Rollback(ctx)
	deadline, err := cleanupSessionDeadline(ctx, tx, cid, cleanupAdmissionSession(r, req.ClientVersion))
	if err != nil || !deadline.After(time.Now().Add(time.Minute)) {
		util.WriteError(w, 409, "fresh heartbeat from this exact client session required")
		return
	}
	if err = cleanupMaintenanceCheck(ctx, tx); err != nil {
		util.WriteError(w, 409, "cleanup maintenance gate unavailable or active")
		return
	}
	// A release that cannot take a permit mode never receives a day permit: the
	// permit names its mode, and a directory-mode plaza day has no name list.
	if !slices.Contains(nasCleanupDayModeVersions, req.ClientVersion) {
		util.WriteError(w, 409, nasCleanupDayNamesOnlyBlock)
		return
	}
	// Shared with the loader's exclusive lock: a roster import never races a permit.
	if _, err = tx.Exec(ctx, `SELECT nas_cleanup_gss_roster_lock(false)`); err != nil {
		util.WriteError(w, 500, "GSS roster lock unavailable")
		return
	}
	loaded, err := cleanupDayGSSRoster(ctx, tx)
	if err != nil {
		util.WriteError(w, 500, "GSS delivery source roster unavailable")
		return
	}
	if !loaded {
		util.WriteError(w, 409, nasCleanupDayGSSHoldsBlock)
		return
	}
	// The first mismatch stops the lane: once a unit was permitted, any state
	// but deleted, permitted (in flight, or expired and resumable: the client's
	// intent journal refuses to continue without a terminal receipt) or retired
	// means a client refusal or a partial receipt. No plan of the connection
	// gets a successor until the operator closes that unit's plan; pausing or
	// re-enabling it does not lift the halt. The lane lock serializes this read
	// with receipts, so a refusal committed meanwhile is always seen.
	if _, err = tx.Exec(ctx, nasCleanupDayLaneLockSQL, cid); err != nil {
		util.WriteError(w, 500, "day cleanup lane lock unavailable")
		return
	}
	// Swap units this request skips: every swap while the swap lane is halted,
	// and every swap after one whose re-check did not complete (swapRetry). A
	// skipped unit stays as it is and costs no check, so the units behind it
	// (collated, KE) still get their turn. At most 25 units are checked and
	// nasCleanupDaySwapSkipMax skipped. A halt is only ever recorded by a
	// request that then returns, so one read serves the whole request.
	var swapHalted *int64
	if err = tx.QueryRow(ctx, `SELECT nas_cleanup_day_swap_halted($1)`, cid).Scan(&swapHalted); err != nil {
		util.WriteError(w, 500, "day cleanup swap halt check unavailable")
		return
	}
	deferred := []int64{}
	swapRetry := false
	for checks := 25; checks > 0 && len(deferred) < nasCleanupDaySwapSkipMax; {
		// Checked before every unit, so a resumed unit this loop just refused
		// halts the lane in the same request (its refusal is committed).
		var halted int64
		err = tx.QueryRow(ctx, nasCleanupDayHaltSQL, cid).Scan(&halted)
		if err == nil {
			if err = tx.Commit(ctx); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			util.WriteError(w, 409, fmt.Sprintf("%s: unit %d", nasCleanupDayHaltBlock, halted))
			return
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			util.WriteError(w, 500, "day cleanup halt check unavailable")
			return
		}
		var unitID int64
		var permit nasCleanupDayPermit
		var until time.Time
		var names []nasCleanupDayName
		var admitted int64
		var nextAttempt int
		var gssIndex string
		// A Keep Everything unit never qualifies here (it is refused below).
		err = tx.QueryRow(ctx, `SELECT u.id,u.plan_id,p.plan_sha256,u.stream_id,u.relative_dir,u.local_date::text,u.files,u.bytes,u.names,p.approved_until,
  coalesce(p.admitted_bytes,p.bytes),p.gss_index_sha256,u.attempt+1
 FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE p.mode='enabled' AND p.approved_until>clock_timestamp()+interval '1 minute' AND p.connection_id=$1
  AND (u.state='pending' OR (u.state='permitted' AND u.permit_expires_at<=clock_timestamp())) AND p.gss_index_sha256<>''
  AND u.id<>ALL($2)
 ORDER BY u.plan_id,u.ordinal LIMIT 1 FOR UPDATE OF u SKIP LOCKED FOR SHARE OF p`, cid, deferred).Scan(&unitID, &permit.PlanID, &permit.PlanSHA,
			&permit.StreamID, &permit.RelativeDir, &permit.LocalDate, &permit.Files, &permit.Bytes, &names, &until, &admitted, &gssIndex, &nextAttempt)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			util.WriteError(w, 500, "day cleanup unit unavailable")
			return
		}
		if err = cleanupDayGSSCovers(ctx, tx, gssIndex); err != nil {
			util.WriteError(w, 409, err.Error())
			return
		}
		// A unit's own lane switch is checked immediately before every permit:
		// a lane turned off after enable issues nothing more. A unit whose lane
		// is off stays pending, so turning the lane back on resumes it.
		if err = s.cleanupDayLaneEnabled(ctx, tx, permit.StreamID); err != nil {
			util.WriteError(w, 409, err.Error())
			return
		}
		// A unit admitted before its permit mode existed (or one whose names do
		// not match the mode the client requires) is refused, never permitted,
		// and the loop moves on to the next unit. The mode follows the authority
		// row for the stream, the same row the permit's window comes from.
		permitWindow, found, werr := cleanupDayAuthorityWindow(ctx, tx, permit.StreamID)
		if werr != nil {
			util.WriteError(w, 500, "day cleanup window unavailable")
			return
		}
		if !found {
			if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, unitID, nasCleanupDayWindowUnknownBlock); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			continue
		}
		unit := nasCleanupDayUnit{RelativeDir: permit.RelativeDir, LocalDate: permit.LocalDate, StreamID: permit.StreamID, Files: permit.Files, Bytes: permit.Bytes, Names: names}
		if len(names) > 0 != (cleanupDayModeOf(permitWindow, unit) == nasCleanupDayNames) {
			if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, unitID, nasCleanupDayNamesOnlyBlock); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			continue
		}
		// Only the swap-day release checks a swap's covers before it unlinks,
		// so no other release is ever permitted one; like a release mismatch,
		// the unit stays as it is for that release.
		if cleanupDaySwap(permitWindow, unit) && !slices.Contains(nasSwapDayVersions, req.ClientVersion) {
			util.WriteError(w, 409, nasCleanupDaySwapClientBlock)
			return
		}
		// While the swap lane is halted (until an audited lift, stoaramactl
		// nas-day-swap-halt), no swap unit is permitted; other units go on.
		swapUnit := cleanupDaySwap(permitWindow, unit)
		if swapUnit && (swapHalted != nil || swapRetry) {
			deferred = append(deferred, unitID)
			continue
		}
		checks--
		// The typed enable proof identifies name-size days before doing HEADs.
		// A cheap unlocked resource read avoids rechecking hundreds of objects
		// while a heartbeat is stale; the locked final check still gates mint.
		var nameSizeAtEnable bool
		if permitWindow.KeepEverything {
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts WHERE unit_id=$1 AND phase='enable' AND evidence_kind='raw_name_size')`, unitID).Scan(&nameSizeAtEnable); err != nil {
				util.WriteError(w, 503, "day cleanup name-size enable proof unavailable")
				return
			}
		}
		if nameSizeAtEnable {
			if !nasDayAccountedVersion(req.ClientVersion) {
				util.WriteError(w, 409, "Keep Everything name-size raw survivor requires the day-accounted client")
				return
			}
			ready, err := cleanupDayNameSizeResources(ctx, tx, cid, req.ClientVersion, false)
			if err != nil {
				util.WriteError(w, 503, "day cleanup name-size resource proof unavailable")
				return
			}
			if !ready {
				util.WriteJSON(w, http.StatusOK, map[string]any{"unit": nil, "reason": nasCleanupDayNameSizeResourceBlock})
				return
			}
		}
		// A swap or name-size re-check that could not complete is not a
		// mismatch: roll it back, without recording a refusal or granting a permit.
		if swapUnit || nameSizeAtEnable {
			if _, err = tx.Exec(ctx, `SAVEPOINT nas_cleanup_day_swap_check`); err != nil {
				util.WriteError(w, 500, "day cleanup re-check unavailable")
				return
			}
		}
		// The last GSS proof is taken here, immediately before this permit: an
		// output that vanished since enable refuses the unit.
		var entries []nasCleanupDayEntry
		var covers, servedCovers []nasCleanupDayCover
		err = nil
		if swapUnit {
			// Admission and enable are prospective; only a permit authorizes
			// unlink. Missing physical proof defers this day, never the lane.
			servedCovers, err = cleanupDayServeCheck(ctx, tx, unit)
		}
		if err == nil {
			entries, covers, err = cleanupDayCheck(ctx, tx, unit, s.r2, cleanupDayGSSProof{Phase: "permit", PlanID: permit.PlanID, UnitID: unitID, Attempt: nextAttempt})
		}
		if err == nil && swapUnit {
			covers, err = mergeDeliveryCheckCovers(covers, servedCovers)
		}
		if swapUnit && errors.Is(err, errCleanupDayServeCheck) {
			if _, err = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT nas_cleanup_day_swap_check`); err != nil {
				util.WriteError(w, 500, "day cleanup swap check unavailable")
				return
			}
			deferred = append(deferred, unitID)
			continue
		}
		if err != nil && nameSizeAtEnable && cleanupDayTransient(err) {
			if _, err = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT nas_cleanup_day_swap_check`); err != nil {
				util.WriteError(w, 503, "day cleanup name-size re-check unavailable")
				return
			}
			util.WriteJSON(w, http.StatusOK, map[string]any{"unit": nil, "reason": "Keep Everything name-size survivor re-check incomplete; retry"})
			return
		}
		if err != nil && swapUnit && cleanupDayTransient(err) {
			if _, err = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT nas_cleanup_day_swap_check`); err != nil {
				util.WriteError(w, 500, "day cleanup swap check unavailable")
				return
			}
			deferred, swapRetry = append(deferred, unitID), true
			continue
		}
		if err != nil && swapUnit {
			// The first mismatch: refuse the unit and halt the swap lane, committed
			// at once so nothing later in this request can roll the halt back.
			refusal := fmt.Sprintf("%s: %v", nasCleanupDaySwapRecheckBlock, err)
			if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, unitID, refusal); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_day_swap_halts(unit_id,refusal) VALUES($1,$2)`, unitID, refusal); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			if err = tx.Commit(ctx); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			util.WriteError(w, 409, fmt.Sprintf("%s: unit %d", nasCleanupDaySwapRecheckBlock, unitID))
			return
		}
		if err != nil {
			if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, unitID, err.Error()); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			continue
		}
		// A name-size twin relies on the day-accounted client's literal
		// nofollow stat of every named file and repeated check just before each
		// unlink. Use the receipts written by this exact permit-time check,
		// including mixed exact-SHA/name-size days. Incompatible clients leave
		// the unit pending and roll back the whole prospective permit.
		var nameSize bool
		if permitWindow.KeepEverything {
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts
    WHERE unit_id=$1 AND evidence_kind='raw_name_size'
     AND (phase='enable' OR (phase='permit' AND raw_permit_attempt=$2)))`, unitID, nextAttempt).Scan(&nameSize); err != nil {
				util.WriteError(w, 500, "day cleanup name-size receipt check unavailable")
				return
			}
			if nameSize && !nasDayAccountedVersion(req.ClientVersion) {
				util.WriteError(w, 409, "Keep Everything name-size raw survivor requires the day-accounted client")
				return
			}
		}
		if nameSize {
			files, bytes := cleanupDayMedia(entries)
			if files != unit.Files || bytes != unit.Bytes {
				// A bulk twin plan may not silently drop a reviewed name. Keep
				// the whole unit and halt before the next permit.
				const refusal = "Keep Everything name-size unit differs from its exact reviewed media"
				if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, unitID, refusal); err != nil || tx.Commit(ctx) != nil {
					util.WriteError(w, 500, "day cleanup refusal failed")
					return
				}
				util.WriteError(w, 409, refusal)
				return
			}
		}
		// The check read the window again. A swap is decided by its covers, and
		// they must agree with the window this permit carries: if the window
		// moved between the two reads, nothing is permitted now (the unit stays
		// as it is), so no release ever gets in-window raw without covers.
		if swap := len(covers) > 0; swap != cleanupDaySwap(permitWindow, unit) || (swap && !slices.Contains(nasSwapDayVersions, req.ClientVersion)) {
			util.WriteError(w, 409, nasCleanupDaySwapWindowBlock)
			return
		}
		committed, err := cleanupDayCommittedBytes(ctx, tx, permit.PlanID, unitID)
		if err != nil {
			util.WriteError(w, 500, "day cleanup budget unavailable")
			return
		}
		if committed+unit.Bytes > admitted {
			util.WriteError(w, 409, nasCleanupDayBudgetBlock)
			return
		}
		// A directory-mode permit covers the whole directory-day: only a fresh,
		// exact stream-day inventory of that day may authorize it. The exact check
		// proves the unit's bytes are the inventory's, so the pilot charge below
		// is the inventory's bytes.
		if err = cleanupDayInventoryCheck(ctx, tx, permitWindow, unit, entries); err != nil {
			if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`, unitID, err.Error()); err != nil {
				util.WriteError(w, 500, "day cleanup refusal failed")
				return
			}
			continue
		}
		secret := make([]byte, 32)
		if _, err = rand.Read(secret); err != nil {
			util.WriteError(w, 500, "day cleanup permit unavailable")
			return
		}
		permit.UnitID, permit.Token = unitID, hex.EncodeToString(secret)
		permit.Timezone = permitWindow.Timezone
		permit.Mode = cleanupDayModeOf(permitWindow, unit)
		permit.Covers = covers
		// A release that verifies against its embedded frozen pin is only issued
		// a permit when the live window equals that pin, so its independent
		// cleanup_day_refusal reaches the same answer the server did. The bytes
		// of a permit such a release cannot confirm are never charged.
		if nasDayNeedsMatchingPin(req.ClientVersion) {
			pinned, ok := cleanupEmbeddedWindow(permitWindow.StreamID, permitWindow.Timezone)
			if !ok || !pinned.start.Equal(permitWindow.start) || !pinned.end.Equal(permitWindow.end) {
				if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='refused',refusal=$2,updated_at=now() WHERE id=$1`,
					unitID, nasCleanupDayClientWindowBlock); err != nil {
					util.WriteError(w, 500, "day cleanup refusal failed")
					return
				}
				continue
			}
		} else {
			permit.KeepStartAt, permit.KeepEndAt = permitWindow.start, permitWindow.end
		}
		// The global pilot budget: a unit counts at its full bytes from its first
		// permit on, so a resume adds nothing and nothing is ever refunded.
		if err = cleanupDaySpendPilot(ctx, tx, unitID, unit.Bytes); err != nil {
			util.WriteError(w, 409, err.Error())
			return
		}
		// A live-window release checks a directory-mode unit name by name too.
		if permit.Mode == nasCleanupDayNames || nasDayVerifiesLiveWindow[req.ClientVersion] {
			permit.Entries = entries
		}
		if permit.Mode == nasCleanupDayNames {
			// A names permit leaves a named file on the NAS only while its R2
			// counterpart is not live (a Keep Everything unit); count those.
			if files, _ := cleanupDayMedia(entries); files < int64(len(names)) {
				permit.DroppedNames = int64(len(names)) - files
			}
		}
		// A fresh session is required to receive the permit, but its expiry is
		// not tied to that heartbeat: the unlink pass runs inside the permit
		// even when the next heartbeat lands later than five minutes.
		expires := time.Now().Add(nasCleanupDayPermitTTL)
		if until.Before(expires) {
			expires = until
		}
		var permitEntries []byte
		if nasDayAccountedVersion(req.ClientVersion) {
			permitEntries, err = json.Marshal(entries)
			if err != nil || len(permitEntries) > 4<<20 {
				util.WriteError(w, 409, "day permit exact receipt manifest exceeds its bound")
				return
			}
		}
		if nameSize {
			// A pending resource hold is not a data refusal. It rolls back
			// the prospective permit and its proof/charge, and the already
			// enabled plan automatically becomes runnable on a fresh heartbeat.
			ready, err := cleanupDayNameSizeResources(ctx, tx, cid, req.ClientVersion, true)
			if err != nil {
				util.WriteError(w, 503, "day cleanup name-size resource proof unavailable")
				return
			}
			if !ready {
				util.WriteJSON(w, http.StatusOK, map[string]any{"unit": nil, "reason": nasCleanupDayNameSizeResourceBlock})
				return
			}
		}
		if err = tx.QueryRow(ctx, `UPDATE nas_cleanup_day_units SET state='permitted',attempt=attempt+1,permit_token_sha256=$2,
 permit_expires_at=$3,dropped_names=$4,permit_entries=$5::jsonb,updated_at=now() WHERE id=$1 RETURNING attempt,permit_expires_at`, unitID, cleanupSHA([]byte(permit.Token)), expires, permit.DroppedNames, permitEntries).Scan(&permit.Attempt, &permit.ExpiresAt); err != nil {
			util.WriteError(w, 500, "day cleanup permit failed")
			return
		}
		if err = tx.Commit(ctx); err != nil {
			util.WriteError(w, 500, "day cleanup permit failed")
			return
		}
		util.WriteJSON(w, 200, map[string]any{"unit": permit})
		return
	}
	if err = tx.Commit(ctx); err != nil {
		util.WriteError(w, 500, "day cleanup refusal failed")
		return
	}
	if swapRetry {
		util.WriteError(w, 503, fmt.Sprintf("%s: units %s", nasCleanupDaySwapRetryBlock, nasCleanupClipIDs(deferred)))
		return
	}
	util.WriteJSON(w, 200, map[string]any{"unit": nil})
}

// cleanupEmbeddedPolicyWindow is the frozen pin's identity row for a stream:
// timezone and the keep-everything pin. It is never a window: the window is the
// live ledger authority read through cleanupDayAuthorityWindow. Only the
// permit's advisory timezone label and non-authoritative reads use this.
func cleanupEmbeddedPolicyWindow(stream int64) cleanupKeepWindow {
	policy, _ := cleanupEmbeddedPolicy()
	return policy.Streams[stream]
}

// cleanupEmbeddedWindow is the frozen pin's window for a stream, or ok=false
// when the pin does not name it. It is history and identity only: the live
// ledger is the window. It is read solely to decide whether an older NAS client
// - which still verifies against this pin - can independently confirm a permit
// the live authority issued.
func cleanupEmbeddedWindow(stream int64, timezone string) (cleanupKeepWindow, bool) {
	policy, err := cleanupEmbeddedPolicy()
	if err != nil {
		return cleanupKeepWindow{}, false
	}
	w, ok := policy.Streams[stream]
	if !ok || w.Timezone != timezone || !w.end.After(w.start) {
		return cleanupKeepWindow{}, false
	}
	return w, true
}

// cleanupDayCommittedBytes is what a plan has already committed beyond this
// unit: each other unit at the larger of its last receipt's media bytes and
// its own total once it was permitted or deleted. A unit's first permit adds
// its own bytes; its resumes add nothing, because the count excludes the
// asking unit. A plan's admitted total therefore bounds its whole deletion,
// across units, attempts and restarts.
func cleanupDayCommittedBytes(ctx context.Context, q cleanupDayQuerier, planID, unitID int64) (int64, error) {
	var committed int64
	err := q.QueryRow(ctx, `SELECT coalesce(sum(greatest(
    coalesce((SELECT max((e->>'media_bytes')::bigint) FROM jsonb_array_elements(u.receipts) e),0),
    CASE WHEN u.state='permitted' THEN u.bytes ELSE 0 END)),0)
  FROM nas_cleanup_day_units u WHERE u.plan_id=$1 AND u.id<>$2`, planID, unitID).Scan(&committed)
	return committed, err
}

type nasCleanupDayReceipt struct {
	Attempt        int                   `json:"attempt"`
	Outcome        nasCleanupDayOutcome  `json:"outcome"`
	MediaFiles     int64                 `json:"media_files"`
	MediaBytes     int64                 `json:"media_bytes"`
	SidecarFiles   int64                 `json:"sidecar_files"`
	SidecarBytes   int64                 `json:"sidecar_bytes"`
	RemainingFiles int64                 `json:"remaining_files"`
	Refusal        string                `json:"refusal"`
	ClientVersion  string                `json:"client_version"`
	Removed        *[]nasCleanupDayEntry `json:"removed,omitempty"`
	Remaining      *[]nasCleanupDayEntry `json:"remaining,omitempty"`
}

func (rc nasCleanupDayReceipt) valid() bool {
	counts := rc.MediaFiles >= 0 && rc.MediaBytes >= 0 && rc.SidecarFiles >= 0 && rc.SidecarBytes >= 0 && rc.RemainingFiles >= 0 &&
		rc.MediaFiles <= 1<<20 && rc.SidecarFiles <= 1<<20 && len(rc.Refusal) <= 500
	switch rc.Outcome {
	case nasCleanupDayDeleted:
		return counts && rc.RemainingFiles == 0 && rc.Refusal == ""
	case nasCleanupDayPartial:
		// A first mismatch can leave every selected name absent (e.g. an
		// external disappearance of the last name). Preserve the refusal,
		// never report clean deletion or account it as terminal.
		return counts && (rc.RemainingFiles > 0 ||
			nasDayAccountedVersion(rc.ClientVersion) && rc.RemainingFiles == 0 && rc.Refusal != "")
	case nasCleanupDayRefused:
		return counts && rc.MediaFiles == 0 && rc.SidecarFiles == 0 && rc.Refusal != ""
	default:
		return false
	}
}

// Use the same persisted-partition validator as the storage survivor fence.
func cleanupDayExactReceipt(ctx context.Context, q cleanupDayQuerier, permit, receipt []byte, namesMode bool) (bool, error) {
	var exact bool
	err := q.QueryRow(ctx, `SELECT nas_cleanup_day_exact_receipt_valid($1::jsonb,$2::jsonb,$3)`, permit, receipt, namesMode).Scan(&exact)
	return exact, err
}

// nasCleanupDayStatusUnit is a unit as the status read returns it.
type nasCleanupDayStatusUnit struct {
	nasCleanupDayUnit
	Receipts []nasCleanupDayReceipt `json:"receipts"`
}

// cleanupDayDeletedMedia totals the media unlinked under a plan's permits. A dir
// permit's receipt counts what that attempt found and unlinked, so a unit's
// receipts add up. A names permit's receipt counts every listed name now absent,
// including those an earlier attempt unlinked, so only the unit's last
// non-refused receipt counts: a refusal unlinks nothing and reports zero.
// Receipts are appended in attempt order.
func cleanupDayDeletedMedia(units []nasCleanupDayStatusUnit) (files, bytes int64) {
	for _, u := range units {
		receipts := u.Receipts
		// A names-mode unit is the one whose permit listed its exact media, and
		// admission already proved that list matches the mode. A directory-mode
		// unit names none; its receipts are per attempt.
		if cleanupDayModeOfStream(u.StreamID, u) == nasCleanupDayNames {
			receipts = nil
			for i := len(u.Receipts) - 1; i >= 0; i-- {
				if u.Receipts[i].Outcome != nasCleanupDayRefused {
					receipts = u.Receipts[i : i+1]
					break
				}
			}
		}
		for _, rc := range receipts {
			files += rc.MediaFiles
			bytes += rc.MediaBytes
		}
	}
	return files, bytes
}

// One receipt per directory permit; a retried identical receipt is a no-op.
// A recovered, durable receipt describes the release that actually held its
// permit. It must not be rewritten to the new release. Only the reviewed
// recovery release can submit the immediately preceding release's receipt;
// ordinary permit admission still requires an exact current session.
func (s *Server) cleanupDayReceiptConnection(w http.ResponseWriter, r *http.Request, declared string) (int64, bool) {
	current, admitted := nasRequestWorkVersion(r, nasConnectionCleanup)
	if !admitted || current != nasReceiptRecoveryClientVersion || declared != nasRangeResumeClientVersion {
		return s.cleanupDayConnection(w, r, declared)
	}
	return s.nasConnection(r.Context(), w, r, nasConnectionCleanup)
}

func (s *Server) handleAccountNASCleanupDayReceipt(w http.ResponseWriter, r *http.Request) {
	var req struct {
		nasCleanupDayReceipt
		UnitID int64  `json:"unit_id"`
		Token  string `json:"permit_token"`
	}
	if util.DecodeJSON(r, &req) != nil || req.UnitID <= 0 || req.Attempt <= 0 || !stitchSHA(req.Token) || !req.valid() {
		util.WriteError(w, 400, "exact unit, attempt, permit token and a consistent receipt required")
		return
	}
	cid, ok := s.cleanupDayReceiptConnection(w, r, req.ClientVersion)
	if !ok {
		return
	}
	receipt, _ := json.Marshal(req.nasCleanupDayReceipt)
	ctx := r.Context()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		util.WriteError(w, 500, "day cleanup receipt unavailable")
		return
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, nasCleanupDayLaneLockSQL, cid); err != nil {
		util.WriteError(w, 500, "day cleanup lane lock unavailable")
		return
	}
	var state string
	var attempt int
	var tokenSHA *string
	var duplicate, conflict, namesMode bool
	var permitEntries []byte
	err = tx.QueryRow(ctx, `SELECT u.state,u.attempt,u.permit_token_sha256,u.permit_entries,u.names IS NOT NULL,
 EXISTS(SELECT 1 FROM jsonb_array_elements(u.receipts) e WHERE e=$3::jsonb),
 EXISTS(SELECT 1 FROM jsonb_array_elements(u.receipts) e WHERE (e->>'attempt')::int=$4)
 FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE u.id=$1 AND p.connection_id=$2 FOR UPDATE OF u`, req.UnitID, cid, string(receipt), req.Attempt).Scan(&state, &attempt, &tokenSHA, &permitEntries, &namesMode, &duplicate, &conflict)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, http.StatusServiceUnavailable, "day cleanup receipt unavailable")
		return
	}
	if errors.Is(err, pgx.ErrNoRows) || tokenSHA == nil || *tokenSHA != cleanupSHA([]byte(req.Token)) || attempt != req.Attempt {
		util.WriteError(w, 409, "receipt does not match the unit's permit")
		return
	}
	if duplicate {
		util.WriteJSON(w, 200, map[string]any{"unit_id": req.UnitID, "state": state})
		return
	}
	if conflict || (state != "permitted" && state != "retired") {
		util.WriteError(w, 409, "contradictory day cleanup receipt")
		return
	}
	next := map[nasCleanupDayOutcome]string{nasCleanupDayDeleted: "deleted", nasCleanupDayRefused: "client_refused", nasCleanupDayPartial: "pending"}[req.Outcome]
	if next == "pending" && state == "retired" {
		next = "retired"
	}
	exact := false
	if nasDayAccountedVersion(req.ClientVersion) && (req.Outcome == nasCleanupDayPartial || req.Outcome == nasCleanupDayDeleted) {
		exact, err = cleanupDayExactReceipt(ctx, tx, permitEntries, receipt, namesMode)
		if err != nil {
			util.WriteError(w, 503, "day cleanup exact receipt unavailable")
			return
		}
		if req.Outcome == nasCleanupDayDeleted && !exact {
			util.WriteError(w, 409, "day cleanup exact terminal receipt does not match permit")
			return
		}
	}
	if state == "permitted" && next == "pending" && exact {
		// An accounted partial is terminal without changing the original
		// permit, digest or charge. Survivors go through a fresh plan.
		removed, _ := json.Marshal(*req.Removed)
		if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_day_removals(unit_id,attempt,connection_id,relative_path,size_bytes,sidecar)
 SELECT u.id,$2,$3,u.relative_dir||'/'||e.name,e.size_bytes,e.sidecar
 FROM nas_cleanup_day_units u CROSS JOIN jsonb_to_recordset($4::jsonb) AS e(name text,size_bytes bigint,sidecar boolean)
 WHERE u.id=$1`, req.UnitID, req.Attempt, cid, removed); err != nil {
			util.WriteError(w, 500, "day cleanup exact removal registration failed")
			return
		}
		next = "accounted"
	}
	if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state=$2,receipts=receipts||jsonb_build_array($3::jsonb),
 refusal=CASE WHEN $2='client_refused' THEN $4 ELSE refusal END,permit_expires_at=NULL,updated_at=now() WHERE id=$1`,
		req.UnitID, next, string(receipt), req.Refusal); err != nil || tx.Commit(ctx) != nil {
		util.WriteError(w, 500, "day cleanup receipt failed")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"unit_id": req.UnitID, "state": next})
}
