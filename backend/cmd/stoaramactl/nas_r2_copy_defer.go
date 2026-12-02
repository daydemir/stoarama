package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Raw copy rows for hours whose stitched output exists or is planned do not
// copy ("we dont need both", Deniz, Nov 26). Stitching covers the collation
// hours, local 08:00-19:59 (delivery hours 1-12) in the stream's keep-20
// timezone. 0307's nas_copy_defer parks those rows and nas_copy_reopen undoes
// it; a parked row keeps its R2 veto.

// One batch is one short transaction: a locked selection and its 0307 move.
const nasCopyMoveBatch = 5000

type nasCopyMove string

const (
	nasCopyDefer  nasCopyMove = "nas_copy_defer"
	nasCopyReopen nasCopyMove = "nas_copy_reopen"
)

// nasKeepHours are daytime hours whose raw keeps copying because no stitched
// output covers them yet. They bind as arrays, never as SQL text.
type nasKeepHours struct {
	streams []int64
	dates   []string
	hours   []int32 // local hour, 7 + delivery_hour
}

func readNASKeepHours(path string) (nasKeepHours, error) {
	var k nasKeepHours
	f, err := os.Open(path)
	if err != nil {
		return k, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	if !scanner.Scan() {
		return k, errors.New("keep-hours: missing header")
	}
	header := strings.Split(scanner.Text(), "\t")
	if len(header) < 3 || header[0] != "stream_id" || header[1] != "local_date" || header[2] != "delivery_hour" {
		return k, errors.New("keep-hours: header must start stream_id, local_date, delivery_hour")
	}
	type keepHour struct {
		stream int64
		date   string
		hour   int
	}
	seen := map[keepHour]bool{}
	for line := 2; scanner.Scan(); line++ {
		fields := strings.Split(scanner.Text(), "\t")
		if len(fields) < 3 {
			return k, fmt.Errorf("keep-hours line %d: malformed", line)
		}
		stream, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || stream <= 0 {
			return k, fmt.Errorf("keep-hours line %d: invalid stream_id", line)
		}
		date, err := time.Parse(time.DateOnly, fields[1])
		if err != nil || date.Format(time.DateOnly) != fields[1] {
			return k, fmt.Errorf("keep-hours line %d: invalid local_date", line)
		}
		hour, err := strconv.Atoi(fields[2])
		if err != nil || hour < 1 || hour > 12 {
			return k, fmt.Errorf("keep-hours line %d: delivery_hour must be 1-12", line)
		}
		key := keepHour{stream, fields[1], hour}
		if seen[key] {
			return k, fmt.Errorf("keep-hours line %d: duplicate row", line)
		}
		seen[key] = true
		k.streams = append(k.streams, stream)
		k.dates = append(k.dates, fields[1])
		k.hours = append(k.hours, int32(7+hour))
	}
	return k, scanner.Err()
}

// nasStitchedRawRows classifies every pending raw copy row ($1-$3: keep hours).
// daytime: an unleased ordinary copy whose start and (end - 1 ms) fall in local
// 08-19 of one local day in its window's timezone. kept: that start or end hour
// is a keep hour. A row without a keep-20 window is never daytime. OFFSET 0
// evaluates each row's classification once instead of at every reference.
const nasStitchedRawRows = ` FROM nas_r2_copy_items c
 LEFT JOIN nas_media_keep20_windows w ON w.stream_id=(c.item->>'stream_id')::bigint
 CROSS JOIN LATERAL (SELECT l.s::date s_date, extract(hour FROM l.s)::int s_hour, l.e::date e_date, extract(hour FROM l.e)::int e_hour
  FROM (SELECT (c.item->>'start_at')::timestamptz AT TIME ZONE w.timezone s,
   ((c.item->>'end_at')::timestamptz - interval '1 millisecond') AT TIME ZONE w.timezone e) l OFFSET 0) t
 CROSS JOIN LATERAL (SELECT
  coalesce(c.work_mode='copy' AND c.lease_token IS NULL AND t.s_date=t.e_date AND t.s_hour BETWEEN 8 AND 19 AND t.e_hour BETWEEN 8 AND 19,false) daytime,
  coalesce((w.stream_id,t.s_date,t.s_hour) IN (SELECT * FROM unnest($1::bigint[],$2::date[],$3::int[]))
   OR (w.stream_id,t.e_date,t.e_hour) IN (SELECT * FROM unnest($1::bigint[],$2::date[],$3::int[])),false) kept OFFSET 0) g
 WHERE c.connection_id=13 AND c.kind='raw' AND c.state='pending'`

const nasDeferredRawRows = ` FROM nas_r2_copy_items c WHERE c.connection_id=13 AND c.kind='raw' AND c.state='deferred'`

const nasCopyRowBytes = `(c.item->>'size_bytes')::bigint`

type nasStitchedRawSummary struct {
	Defer    nasCopyStat `json:"defer"`
	Kept     nasCopyStat `json:"kept_by_keep_hours"`
	Stay     nasCopyStat `json:"stay"`
	Deferred nasCopyStat `json:"deferred"`
	Applied  bool        `json:"applied"`
}

type nasDeferredRawSummary struct {
	Deferred nasCopyStat `json:"deferred"`
	Reopened nasCopyStat `json:"reopened"`
	Applied  bool        `json:"applied"`
}

// printNASCopyMove reports a summary, even one cut short by an error.
func printNASCopyMove(sum any, asJSON bool, text string) {
	if asJSON {
		_ = json.NewEncoder(os.Stdout).Encode(sum)
		return
	}
	fmt.Println(text)
}

type nasCopyMoveDB interface {
	nasCopyDB
	QueryRow(context.Context, string, ...any) pgx.Row
}

func deferStitchedRaw(ctx context.Context, pool nasCopyMoveDB, keep nasKeepHours, apply bool) (nasStitchedRawSummary, error) {
	s := nasStitchedRawSummary{Applied: apply}
	args := []any{keep.streams, keep.dates, keep.hours}
	b := nasCopyRowBytes
	err := pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE g.daytime AND NOT g.kept),coalesce(sum(`+b+`) FILTER(WHERE g.daytime AND NOT g.kept),0),
 count(*) FILTER(WHERE g.daytime AND g.kept),coalesce(sum(`+b+`) FILTER(WHERE g.daytime AND g.kept),0),
 count(*) FILTER(WHERE NOT g.daytime),coalesce(sum(`+b+`) FILTER(WHERE NOT g.daytime),0)`+nasStitchedRawRows, args...).
		Scan(&s.Defer.Objects, &s.Defer.Bytes, &s.Kept.Objects, &s.Kept.Bytes, &s.Stay.Objects, &s.Stay.Bytes)
	if err != nil || !apply {
		return s, err
	}
	s.Deferred, err = moveNASCopyRows(ctx, pool, nasStitchedRawRows+` AND g.daytime AND NOT g.kept`, args, nasCopyDefer)
	return s, err
}

func reopenDeferredRaw(ctx context.Context, pool nasCopyMoveDB, apply bool) (nasDeferredRawSummary, error) {
	s := nasDeferredRawSummary{Applied: apply}
	err := pool.QueryRow(ctx, `SELECT count(*),coalesce(sum(`+nasCopyRowBytes+`),0)`+nasDeferredRawRows).Scan(&s.Deferred.Objects, &s.Deferred.Bytes)
	if err != nil || !apply {
		return s, err
	}
	s.Reopened, err = moveNASCopyRows(ctx, pool, nasDeferredRawRows, nil, nasCopyReopen)
	return s, err
}

// moveNASCopyRows moves the rows `rows` selects through `move` until none
// remain. A partial move is an error: every locked row must move.
func moveNASCopyRows(ctx context.Context, pool nasCopyDB, rows string, args []any, move nasCopyMove) (nasCopyStat, error) {
	var total nasCopyStat
	for {
		moved, err := moveNASCopyBatch(ctx, pool, `SELECT c.id,`+nasCopyRowBytes+rows+fmt.Sprintf(` ORDER BY c.id LIMIT %d FOR UPDATE OF c`, nasCopyMoveBatch), args, move)
		total.Objects += moved.Objects
		total.Bytes += moved.Bytes
		if err != nil || moved.Objects == 0 {
			return total, err
		}
	}
}

func moveNASCopyBatch(ctx context.Context, pool nasCopyDB, query string, args []any, move nasCopyMove) (nasCopyStat, error) {
	var batch nasCopyStat
	tx, err := pool.Begin(ctx)
	if err != nil {
		return batch, err
	}
	defer tx.Rollback(context.Background())
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return batch, err
	}
	ids := []int64{}
	var id, size int64
	if _, err = pgx.ForEachRow(rows, []any{&id, &size}, func() error {
		ids = append(ids, id)
		batch.Bytes += size
		return nil
	}); err != nil || len(ids) == 0 {
		return nasCopyStat{}, err
	}
	var changed int64
	if err = tx.QueryRow(ctx, `SELECT `+string(move)+`($1)`, ids).Scan(&changed); err != nil {
		return nasCopyStat{}, err
	}
	if changed != int64(len(ids)) {
		return nasCopyStat{}, fmt.Errorf("%s moved %d of %d locked rows", move, changed, len(ids))
	}
	if err = tx.Commit(ctx); err != nil {
		return nasCopyStat{}, err
	}
	batch.Objects = changed
	return batch, nil
}
