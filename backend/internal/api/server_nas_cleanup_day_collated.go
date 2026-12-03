package api

import (
	"context"
	"errors"
	"fmt"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"golang.org/x/sync/errgroup"
)

// A collated delivery day mirrors a plaza day under joined/: exactly
// joined/<folder>/<Month>/<DD-Weekday>, holding the stream's hour-collated
// outputs. The owner's rule (Nov 28): only keep-20 needs a NAS copy, and Keep
// Everything stitched media stays on R2; so a non-Keep-Everything collated day
// outside keep 20 and Best-14 leaves the NAS with no copy required, and a Keep
// Everything one only against its exact live R2 object (name and size). A
// collated unit is always names mode: the NAS client unlinks only the listed
// outputs at their catalogued size and refuses the whole unit on the first
// mismatch.
var (
	cleanupDayCollatedDir  = regexp.MustCompile(`^joined/[^/]+/(` + cleanupDayMonthRe + `)/(0[1-9]|[12][0-9]|3[01])-(` + cleanupDayWeekdayRe + `)$`)
	cleanupDayCollatedFile = regexp.MustCompile(`^[^/]*_(20[0-9]{2})_(` + cleanupDayMonthRe + `)_W([1-6])_(` + cleanupDayWeekdayRe + `)_hour_(?:[01][0-9]|2[0-3])(?:_dst2)?(?:_part_[0-9]{2})?_[0-9]{6}-[0-9]{6}\.mp4$`)
)

// cleanupDayFolderOf is the reviewed folder a day directory belongs to: the
// raw rule, or for a collated day the folder under joined/.
func cleanupDayFolderOf(dir string) string {
	if cleanupDayCollatedDir.MatchString(dir) {
		return strings.Split(dir, "/")[1]
	}
	return cleanupFolderKey(dir)
}

// Every catalogued collated output directly in the directory ($1 without
// joined/; $2 its LIKE pattern), with its stream.
const cleanupDayCollatedSQL = `SELECT o.id,o.nas_relative_path,o.start_at,o.end_at,r.stream_id,o.size_bytes,o.object_key
 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id JOIN recordings r ON r.id=h.recording_id
 WHERE o.nas_relative_path LIKE $2 AND strpos(substr(o.nas_relative_path,length($1)+2),'/')=0
 ORDER BY o.nas_relative_path`

// cleanupDayCollatedCheck is cleanupDayCheck for a collated delivery day: the
// unit's named outputs, each catalogued in the directory for this stream and
// date at its exact size, outside the keep window, under no delivery hold,
// and for Keep Everything present live in R2 at its exact key and size.
func cleanupDayCollatedCheck(ctx context.Context, q cleanupDayQuerier, u nasCleanupDayUnit, w cleanupKeepWindow, day time.Time, loc *time.Location, store *r2.Client) ([]nasCleanupDayEntry, error) {
	dir := strings.TrimPrefix(u.RelativeDir, "joined/")
	rows, err := q.Query(ctx, cleanupDayCollatedSQL, dir, cleanupDayDirPattern.Replace(dir)+"/%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	catalogued := map[string]cleanupDayCollatedOutput{}
	var ids []int64
	for rows.Next() {
		var o cleanupDayCollatedOutput
		var p string
		var a, b time.Time
		var stream int64
		if err := rows.Scan(&o.id, &p, &a, &b, &stream, &o.size, &o.key); err != nil {
			return nil, err
		}
		if stream != u.StreamID {
			return nil, errors.New("catalogued collated output in the directory belongs to another stream")
		}
		o.name = path.Base(p)
		named, ok := cleanupDayFileDate(u.RelativeDir, o.name, loc)
		if !ok {
			return nil, errors.New("catalogued collated output name does not name a local date")
		}
		if !named.Equal(day) {
			continue
		}
		if !b.After(a) || a.Before(w.end) && b.After(w.start) {
			return nil, errors.New("catalogued collated output intersects the keep window")
		}
		catalogued[o.name] = o
		ids = append(ids, o.id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var held bool
	// Delivery holds (with their source holds) and the permanent incident
	// roster (0202: incident outputs and incident source clips) keep the day.
	if err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($1::bigint[]) i JOIN recording_collation_outputs o ON o.id=i
 WHERE delivery_nas_held('collated',o.id,'joined/'||o.nas_relative_path,lower(o.sha256),o.size_bytes)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files f WHERE f.kind='collated' AND f.source_id=o.id)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_sources s WHERE s.clip_id=ANY(o.source_clip_ids)))`, ids).Scan(&held); err != nil {
		return nil, err
	}
	if held {
		return nil, errors.New("catalogued collated output is held")
	}
	entries := make([]nasCleanupDayEntry, 0, len(u.Names))
	var named []cleanupDayCollatedOutput
	for _, n := range u.Names {
		o, ok := catalogued[n.Name]
		if !ok || o.size != n.SizeBytes {
			return nil, fmt.Errorf("named collated output %s is not catalogued at its size for this day", n.Name)
		}
		named = append(named, o)
		entries = append(entries, nasCleanupDayEntry{Name: o.name, SizeBytes: o.size})
	}
	if len(entries) == 0 {
		return nil, errors.New("no named collated outputs in the directory-day")
	}
	// A named output the copy lane is (re)writing, or one a per-file plan
	// reserved or issued, is never named: copy repair recreates such a file at
	// its canonical path between lease and receipt. Checked at admission,
	// enable and every permit, in the permit's transaction.
	namedIDs := make([]int64, len(named))
	for i, o := range named {
		namedIDs[i] = o.id
	}
	var copying bool
	if err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($1::bigint[]) i
 WHERE EXISTS(SELECT 1 FROM nas_r2_copy_items c WHERE c.connection_id=13 AND c.kind='collated' AND c.source_id=i AND c.state<>'verified')
  OR nas_cleanup_file_reserved('collated',i)
  OR EXISTS(SELECT 1 FROM recording_collation_outputs o LEFT JOIN recording_collation_output_acks a ON a.output_id=o.id AND a.connection_id=13
    AND a.nas_relative_path=o.nas_relative_path AND a.size_bytes=o.size_bytes WHERE o.id=i
    AND nas_cleanup_day_receipted_absent(13,'joined/'||o.nas_relative_path,o.size_bytes,a.verified_at)))`, namedIDs).Scan(&copying); err != nil {
		return nil, err
	}
	if copying {
		return nil, errors.New("a named collated output is in copy, reserved by per-file cleanup or already receipted absent")
	}
	if w.KeepEverything {
		if store == nil {
			return nil, errors.New("R2 unavailable for the Keep Everything collated copy check")
		}
		if err := cleanupDayCollatedLive(ctx, store, named); err != nil {
			return nil, err
		}
	}
	return entries, nil
}

type cleanupDayCollatedOutput struct {
	id   int64
	name string
	size int64
	key  string
}

// cleanupDayCollatedLive proves every named Keep Everything collated output
// live in R2 at its exact key and size. A day names hundreds of outputs, so the
// HEADs run in parallel like the other day proofs (serially, a 14-unit plan
// outlasted the preparer's 300 s admission request); the first missing,
// resized or unanswered output refuses the unit.
func cleanupDayCollatedLive(ctx context.Context, store *r2.Client, outputs []cleanupDayCollatedOutput) error {
	headCtx, cancel := context.WithTimeout(ctx, nasCleanupDayHeadTimeout)
	defer cancel()
	group, groupCtx := errgroup.WithContext(headCtx)
	group.SetLimit(nasCleanupDayHeads)
	for _, o := range outputs {
		o := o
		group.Go(func() error {
			head, err := store.HeadRefusingRedirect(groupCtx, o.key)
			if err != nil || head.SizeBytes != o.size {
				return fmt.Errorf("Keep Everything collated output %d has no exact live R2 copy", o.id)
			}
			return nil
		})
	}
	return group.Wait()
}
