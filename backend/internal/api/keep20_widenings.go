package api

import "time"

// Keep20WindowWidening is one stream's derived keep-20 widening (0288): the
// effective window is the pinned one widened to contain the live Best-14 ledger
// days. It only ever widens.
type Keep20WindowWidening struct {
	StreamID   int64
	Timezone   string
	PinnedFrom time.Time
	PinnedTo   time.Time
	From       time.Time
	To         time.Time
}

// Keep20WideningsSQL reads 0288's derived effective windows: the pinned window
// and the effective one per stream. A copy classifier widens a stream's pinned
// window to it before deciding a Best-14 day is outside keep-20, so a widened
// day is inside and is copied to the NAS rather than treated as outside footage.
const Keep20WideningsSQL = `SELECT stream_id,timezone,pinned_start_at,pinned_end_at,start_at_effective,end_at_effective
 FROM nas_media_keep20_effective_windows ORDER BY stream_id`

// Keep20EffectivesSQL is the same read under its effective-window name, so a
// caller's intent is visible where it is used.
const Keep20EffectivesSQL = Keep20WideningsSQL

// WidenKeep20Windows is widenKeep20Windows for tools outside this package.
func WidenKeep20Windows(windows map[int64]Keep28Window, widenings []Keep20WindowWidening) map[int64]Keep28Window {
	return widenKeep20Windows(windows, widenings)
}

// widenKeep20Windows widens a pinned window map to each row's bounds. It only
// ever moves an edge outwards: a row whose start is later than the pinned start
// keeps the pinned start, and a row whose end is earlier keeps the pinned end.
// The two pins are not the same selection (0245's copy rule is bound to the
// superseded 28-day one; 0288 derives from the 20-day one), so per-edge union,
// never a whole-row replace, is the only rule that cannot narrow a window. A
// read that returns nothing is a no-op, which is what a database without a
// completed Best-14 ledger load answers.
func widenKeep20Windows(windows map[int64]Keep28Window, widenings []Keep20WindowWidening) map[int64]Keep28Window {
	if len(widenings) == 0 {
		return windows
	}
	out := make(map[int64]Keep28Window, len(windows))
	for id, w := range windows {
		out[id] = w
	}
	for _, g := range widenings {
		w, ok := out[g.StreamID]
		if !ok {
			continue
		}
		if g.From.Before(w.Start) {
			w.Start = g.From
		}
		if g.To.After(w.End) {
			w.End = g.To
		}
		out[g.StreamID] = w
	}
	return out
}
