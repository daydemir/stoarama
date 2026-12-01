package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Keep20AuthorityWindow is one stream's keep window as the live ledger defines
// it: the current served generation's Best-14 days, widened by three local days
// on each end (owner: "keep 20 Is supposed to be best 14 days +3 more on each
// end, just for safety").
//
// It replaces both the frozen pinned window and 0288's widen-only derivation as
// *authority*. The frozen pin (nas_media_keep20_windows) and the superseded
// 28-day fence remain immutable history and stream identity (timezone and the
// keep-everything pin), never the window's edges.
type Keep20AuthorityWindow struct {
	StreamID       int64
	Timezone       string
	KeepEverything bool
	From           time.Time
	To             time.Time
	FirstKeepDay   time.Time
	LastKeepDay    time.Time
	PinnedFrom     time.Time
	PinnedTo       time.Time
}

// Keep20AuthoritySQL reads the authoritative windows: one row per stream the
// latest completed ledger load of the generation the public delivery pin serves
// names. A stream the load does not name has no row, and every caller must then
// keep it.
const Keep20AuthoritySQL = `SELECT stream_id,timezone,keep_everything,start_at_effective,end_at_effective,
 first_keep_day::timestamp,last_keep_day::timestamp,pinned_start_at,pinned_end_at
 FROM nas_media_keep20_effective_windows ORDER BY stream_id`

// Keep20AuthorityWindows reads the authoritative keep windows inside the
// caller's transaction or pool. An absent relation (a database older than 0290)
// or an empty result is no authority at all: the caller keeps everything, which
// is the existing unknown hold. Any other failure is an error, never a silent
// pin.
func Keep20AuthorityWindows(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) (map[int64]Keep28Window, error) {
	present, err := keep20AuthorityPresent(ctx, q)
	if err != nil {
		return nil, err
	}
	if !present {
		return map[int64]Keep28Window{}, nil
	}
	rows, err := q.Query(ctx, Keep20AuthoritySQL)
	if err != nil {
		return nil, fmt.Errorf("keep window authority unavailable: %w", err)
	}
	defer rows.Close()
	out := map[int64]Keep28Window{}
	for rows.Next() {
		var w Keep20AuthorityWindow
		if err := rows.Scan(&w.StreamID, &w.Timezone, &w.KeepEverything, &w.From, &w.To,
			&w.FirstKeepDay, &w.LastKeepDay, &w.PinnedFrom, &w.PinnedTo); err != nil {
			return nil, fmt.Errorf("keep window authority unavailable: %w", err)
		}
		out[w.StreamID] = Keep28Window{StreamID: w.StreamID, Timezone: w.Timezone,
			BestStart: w.FirstKeepDay.AddDate(0, 0, 3).Format(time.DateOnly),
			Start:     w.From, End: w.To, KeepEverything: w.KeepEverything}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("keep window authority unavailable: %w", err)
	}
	return out, nil
}

// keep20AuthorityPresent probes for 0290's view without raising. A query that
// raises aborts the whole transaction (25P02), so probing by querying the view
// and swallowing 42P01 would poison every statement after it.
func keep20AuthorityPresent(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) (bool, error) {
	const probe = `SELECT to_regclass('nas_media_keep20_effective_windows') IS NOT NULL`
	rows, err := q.Query(ctx, probe)
	if err != nil {
		return false, fmt.Errorf("keep window authority unavailable: %w", err)
	}
	defer rows.Close()
	present := false
	for rows.Next() {
		if err := rows.Scan(&present); err != nil {
			return false, fmt.Errorf("keep window authority unavailable: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("keep window authority unavailable: %w", err)
	}
	return present, nil
}

// Keep20DayWindow is one stream's authoritative day-lane window, read from the
// same view the copy queue reads. found=false means the authoritative ledger
// does not name the stream: the day lane keeps every one of its days.
type Keep20DayWindow struct {
	Timezone       string
	Start          time.Time
	End            time.Time
	KeepEverything bool
}

// Keep20DayWindowOf reads one stream's day-lane window. A stream the authority
// does not name is (Keep20DayWindow{}, false, nil), never an error: an unknown
// stream keeps its days, it does not fail the lane.
func Keep20DayWindowOf(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, stream int64) (Keep20DayWindow, bool, error) {
	var tz *string
	var start, end *time.Time
	var keep *bool
	err := q.QueryRow(ctx, `SELECT timezone,start_at,end_at,keep_everything FROM nas_cleanup_day_window($1)`,
		stream).Scan(&tz, &start, &end, &keep)
	if errors.Is(err, pgx.ErrNoRows) {
		return Keep20DayWindow{}, false, nil
	}
	if err != nil {
		return Keep20DayWindow{}, false, fmt.Errorf("keep window authority unavailable: %w", err)
	}
	if tz == nil || start == nil || end == nil || keep == nil {
		return Keep20DayWindow{}, false, nil
	}
	return Keep20DayWindow{Timezone: *tz, Start: *start, End: *end, KeepEverything: *keep}, true, nil
}
