package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// heldFirstCleanupHold is protect.sql's nas_cleanup_hold set before Dec 6. It builds every held file first, so a key
// filter can't reach it: at prod scale the wire's live hold check took 79 s for 80 keys (STOP-20261206-go4-record).
const heldFirstCleanupHold = `WITH held AS (SELECT kind,source_id FROM nas_cleanup_reserved_files
 UNION SELECT 'raw',h.clip_id FROM nas_cleanup_source_holds h JOIN nas_cleanup_plans p ON p.id=h.plan_id
 WHERE p.mode<>'retired' OR EXISTS(SELECT 1 FROM nas_cleanup_items i WHERE i.plan_id=p.id AND (i.delete_ever_issued OR i.state IN ('delete_issued','unverified','media_deleted_sidecar_failed'))))
 SELECT 'nas_cleanup_hold',c.object_key FROM held h JOIN recording_clips c ON h.kind='raw' AND c.id=h.source_id WHERE c.bucket='stoarama'
 UNION SELECT 'nas_cleanup_hold',o.object_key FROM held h JOIN recording_collation_outputs o ON h.kind='collated' AND o.id=h.source_id`

// liveHoldScaleClips etc. seed the cleanup tables near prod's Dec 6 shape (1,446 plans, 353k items, 577k source
// holds, 2.2M clips, 175k outputs), large enough that building a whole hold set is the plan Postgres would pick for
// the held-first form.
const (
	liveHoldScaleClips   = 300000
	liveHoldScaleOutputs = 50000
	liveHoldScalePlans   = 1500
	liveHoldScaleEntries = 200 // manifest entries per plan
)

// The live hold check must reach the batch keys through each set's key index at every batch size the wire uses (80,
// retire's keV3BatchSize, record's keV3RecordMax), and the rewritten nas_cleanup_hold set must export exactly the
// held-first set's rows. CI asserts plans and rows, never wall-clock time; prod timing is a read-only proof per deploy.
func TestLiveHoldQueryIsKeyDrivenPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,clip_start_at,clip_end_at,
 display_path) SELECT 70,1,'e',CASE WHEN i%97=0 THEN 'other' ELSE 'stoarama' END,'managed/lh/'||i||'.mp4',10,now(),now(),now()+interval '1 minute',
 'S7/lh/'||i||'.mp4'
 FROM generate_series(1,$1::int) i`, liveHoldScaleClips)
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,
 manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(900,'lh__recording-70__date-2026-10-07__hour-10__generation-2','lh',2,70,'2026-10-07',10,'collated','joined/lh/manifest.json',
 repeat('a',64),'{}',1,1,0,0,0)`)
	exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) SELECT 900,i,$1::int,'joined/lh/objects/'||encode(sha256(i::text::bytea),'hex')||'.mp4','lh/'||i||'.mp4',10,
 repeat('c',64),now(),now()+interval '1 minute',ARRAY[1]::bigint[],now() FROM generate_series(1,$1::int) i`, liveHoldScaleOutputs)
	// Plans reserve raw and collated files by id (some ids name no file); every second plan is retired, and its items
	// cover two of three ordinals in every state the rule distinguishes, so missing items, issued deletes and
	// unissued ones all occur.
	exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'lh-'||p,repeat('a',64),(SELECT jsonb_agg(CASE WHEN e%10=0
   THEN jsonb_build_object('kind','collated','source_id',(p*7+e)%($3::int+500)+1)
   ELSE jsonb_build_object('kind','raw','source_id',(p*197+e*13)%($2::int+5000)+1) END)
  FROM generate_series(1,$4::int) e),repeat('b',64),CASE WHEN p%2=0 THEN 'retired' ELSE 'dry_run' END
 FROM generate_series(1,$1::int) p`, liveHoldScalePlans, liveHoldScaleClips, liveHoldScaleOutputs, liveHoldScaleEntries)
	exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,(ARRAY['pending','unverified','delete_issued','deleted','keep'])[1+(p+e)%5],(p*e)%11=0
 FROM generate_series(2,$1::int,2) p, generate_series(1,$2::int) e WHERE e%3<>0`, liveHoldScalePlans, liveHoldScaleEntries)
	exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1+(i%$1::int),1+(i*31)%($2::int+5000)
 FROM generate_series(1,$2::int) i ON CONFLICT DO NOTHING`, liveHoldScalePlans, liveHoldScaleClips)
	exec(`ANALYZE`)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	// The export: the rewritten set returns the held-first set's rows exactly, with raw and collated holds both
	// present and some clips and outputs not held.
	keyed := cleanupHoldSet(t)
	old, cur := liveHoldRows(t, ctx, conn, heldFirstCleanupHold), liveHoldRows(t, ctx, conn, keyed)
	if !slices.Equal(old, cur) {
		t.Fatalf("rewritten nas_cleanup_hold exports %d rows, the held-first set %d", len(cur), len(old))
	}
	raw, collated := 0, 0
	for _, k := range cur {
		if strings.HasPrefix(k, "managed/lh/") {
			raw++
		} else if strings.HasPrefix(k, "joined/lh/") {
			collated++
		}
	}
	if raw == 0 || collated == 0 || raw >= liveHoldScaleClips || collated >= liveHoldScaleOutputs {
		t.Fatalf("seed must hold some, not all, files of each kind: raw %d collated %d", raw, collated)
	}

	// The live check finds a held key and passes an unheld one, inside a batch of the wire's largest size.
	held := map[string]bool{}
	for _, k := range cur {
		held[k] = true
	}
	var free []string
	for i := 1; len(free) < keV3RecordMax; i++ {
		if k := fmt.Sprintf("managed/lh/%d.mp4", i); !held[k] && i%97 != 0 {
			free = append(free, k)
		}
	}
	if s, k := liveHold(t, ctx, conn, free); s != "" {
		t.Fatalf("unheld batch refused by %s on %s", s, k)
	}
	batch := append(slices.Clone(free[:keV3RecordMax-2]), cur[0], cur[len(cur)-1])
	if s, k := liveHold(t, ctx, conn, batch); s != "nas_cleanup_hold" || !held[k] {
		t.Fatalf("held keys in the batch were not refused: %q %q", s, k)
	}

	// The plan, with the wire's own skip pairs: at every wire batch size clips and outputs are reached through their
	// object_key indexes, and no file or cleanup table is read whole nor any manifest decoded.
	for _, n := range []int{80, keV3BatchSize, keV3RecordMax} {
		plan := liveHoldPlan(t, ctx, conn, liveHoldQuery, free[:n])
		if bad := liveHoldScans(plan); len(bad) > 0 {
			t.Fatalf("%d keys: the live hold check builds %v whole", n, bad)
		}
		for _, idx := range []string{"recording_clips_bucket_object_key_key", "r2_collation_outputs_object_key"} {
			if !slices.ContainsFunc(plan, func(p liveHoldNode) bool { return p.Index == idx }) {
				t.Fatalf("%d keys: the plan never uses %s", n, idx)
			}
		}
	}
	// The same check refuses the held-first shape even with the key filter, so it would have caught the defect.
	oldLive := "SELECT * FROM (" + heldFirstCleanupHold + ") q(s,k) WHERE k = ANY($1::text[])"
	if bad := liveHoldScans(liveHoldPlan(t, ctx, conn, oldLive, free[:keV3RecordMax])); !slices.Contains(bad, "manifests") {
		t.Fatalf("the held-first nas_cleanup_hold set passed the plan check: %v", bad)
	}
}

// A refusal names its cause by SQLSTATE (a cancelled check reads 57014, not a bare "unavailable"), or as a deadline,
// and never carries the driver's text.
func TestWireRefusalKeepsSQLState(t *testing.T) {
	const msg = "direct R2 delete live hold check unavailable"
	for cause, want := range map[error]string{
		fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}): msg + " (SQLSTATE 57014)",
		fmt.Errorf("query: %w", context.DeadlineExceeded):                                                                  msg + " (deadline exceeded)",
		errors.New("failed to connect: open /Users/x/.postgresql/root.crt: no such file"):                                  msg,
		nil: msg,
	} {
		if got := wireRefusal(msg, cause).Error(); got != want {
			t.Fatalf("refusal for %v reads %q, want %q", cause, got, want)
		}
	}
}

// cleanupHoldSet is protect.sql's nas_cleanup_hold set.
func cleanupHoldSet(t *testing.T) string {
	t.Helper()
	for _, m := range regexp.MustCompile(`(?s)COPY \((.*?)\) TO STDOUT;`).FindAllStringSubmatch(protectSQL, -1) {
		if strings.HasPrefix(m[1], "SELECT 'nas_cleanup_hold',") {
			return m[1]
		}
	}
	t.Fatal("protect.sql has no nas_cleanup_hold set")
	return ""
}

func liveHoldRows(t *testing.T, ctx context.Context, conn *pgx.Conn, set string) []string {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT k FROM (`+set+`) q(s,k) ORDER BY k COLLATE "C"`)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// liveHold runs the wire's live hold query for keys with no skips: the first hold found, or "" when none.
func liveHold(t *testing.T, ctx context.Context, conn *pgx.Conn, keys []string) (string, string) {
	t.Helper()
	sets, setKeys := liveHoldSkip(keys, keV3Skip{})
	var s, k string
	err := conn.QueryRow(ctx, liveHoldQuery, keys, sets, setKeys).Scan(&s, &k)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}
	return s, k
}

type liveHoldNode struct{ Type, Relation, Index, Function string }

// liveHoldPlan is every node of query's plan for keys, with the wire's own skip pairs when query takes them.
func liveHoldPlan(t *testing.T, ctx context.Context, conn *pgx.Conn, query string, keys []string) []liveHoldNode {
	t.Helper()
	args := []any{keys}
	if strings.Contains(query, "$2") {
		sets, setKeys := liveHoldSkip(keys, keV3Skip{})
		args = append(args, sets, setKeys)
	}
	var raw []byte
	if err := conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	type node struct {
		Type     string `json:"Node Type"`
		Relation string `json:"Relation Name"`
		Index    string `json:"Index Name"`
		Function string `json:"Function Name"`
		Plans    []node `json:"Plans"`
	}
	var top []struct{ Plan node }
	if err := json.Unmarshal(raw, &top); err != nil || len(top) != 1 {
		t.Fatal("unreadable plan", err)
	}
	var out []liveHoldNode
	var walk func(node)
	walk = func(n node) {
		out = append(out, liveHoldNode{n.Type, n.Relation, n.Index, n.Function})
		for _, c := range n.Plans {
			walk(c)
		}
	}
	walk(top[0].Plan)
	return out
}

// liveHoldScans names what the plan builds whole: a file or cleanup table read end to end, or plan manifests decoded
// (the held-first form's reserved-files build).
func liveHoldScans(plan []liveHoldNode) []string {
	var bad []string
	for _, p := range plan {
		if p.Type == "Seq Scan" && slices.Contains([]string{"recording_clips", "recording_collation_outputs",
			"nas_cleanup_source_holds", "nas_cleanup_items", "nas_cleanup_plans"}, p.Relation) {
			bad = append(bad, p.Relation)
		} else if p.Type == "Function Scan" && strings.HasPrefix(p.Function, "jsonb_array_elements") {
			bad = append(bad, "manifests")
		}
	}
	return bad
}
