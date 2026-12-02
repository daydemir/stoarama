// Windowed seam diagnostic: the shipped ExtractWindow + EvaluateFrames on a
// 20 s window of each side, streamed from HTTP. Emits the same
// diagnostic_window20 fields the frozen classifier consumes.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	c "github.com/daydemir/stoarama/backend/internal/collation"
)

type In struct {
	PrevURL string `json:"prev_url"`
	NextURL string `json:"next_url"`
	Reason  string `json:"reason"`
	PrevID  int64  `json:"prev_clip"`
	PrevKeys []string `json:"prev_keys"`
	NextKeys []string `json:"next_keys"`
	NextID  int64  `json:"next_clip"`
}

func toFlags(s []string) []bool {
	out := make([]bool, len(s))
	for i, v := range s {
		out[i] = v == "1"
	}
	return out
}

func main() {
	var in In
	if e := json.NewDecoder(os.Stdin).Decode(&in); e != nil {
		json.NewEncoder(os.Stdout).Encode(map[string]any{"error": e.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	tools := c.Tools{FFmpeg: os.Getenv("V85R_FFMPEG"), FFprobe: os.Getenv("V85R_FFPROBE")}
	pol := c.SeamPolicyFor(c.PolicyV3)
	pol.ShortWindowSeconds = 0
	pol.WindowSeconds = 20
	tail, e1 := c.ExtractWindow(ctx, tools, pol, in.PrevURL, true)
	head, e2 := c.ExtractWindow(ctx, tools, pol, in.NextURL, false)
	out := map[string]any{"tail_frames": len(tail), "head_frames": len(head)}
	if e1 != nil || e2 != nil {
		out["decode_error"] = "window extract failed"
		if e1 != nil {
			out["tail_error"] = e1.Error()
		}
		if e2 != nil {
			out["head_error"] = e2.Error()
		}
		json.NewEncoder(os.Stdout).Encode(out)
		return
	}
	tk := toFlags(in.PrevKeys)
	hk := toFlags(in.NextKeys)
	// A tail seek can return one frame more than the decoded window: align by
	// dropping the surplus oldest flags, never by shifting the window itself.
	if len(tk) > len(tail) {
		tk = tk[len(tk)-len(tail):]
	}
	if len(hk) > len(head) {
		hk = hk[:len(head)]
	}
	if len(tk) != len(tail) || len(hk) != len(head) {
		out["keyflags_error"] = fmt.Sprintf("flags %d/%d frames %d/%d", len(tk), len(hk), len(tail), len(head))
		json.NewEncoder(os.Stdout).Encode(out)
		return
	}
	m := c.EvaluateFrames(pol, tail, head, tk, hk, .033008)
	m.WindowSeconds = 20
	out["match"] = m
	out["policy"] = pol
	out["note"] = "keyframe flags not supplied: key_step_median_mad is 0"
	json.NewEncoder(os.Stdout).Encode(out)
}
