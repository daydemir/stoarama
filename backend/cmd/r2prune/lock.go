package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// lockCondition is a rule's condition. Indefinite is the only type that never
// expires; Age and Date conditions lift on their own.
type lockCondition struct {
	Type string `json:"type"`
}

// lockRule is one rule of Cloudflare's bucket lock read-back. Only its own
// fields are read: an unknown field is not evidence about a prefix.
type lockRule struct {
	ID        string        `json:"id"`
	Enabled   bool          `json:"enabled"`
	Prefix    string        `json:"prefix"`
	Condition lockCondition `json:"condition"`
}

// lockReadback is the JSON body of Cloudflare's
// GET /accounts/{account_id}/r2/buckets/{bucket}/lock response. The bare
// {"rules":[...]} shape is accepted too, so a read-back pasted or re-saved keeps
// its meaning.
type lockReadback struct {
	Result *struct {
		Rules []lockRule `json:"rules"`
	} `json:"result"`
	Rules   []lockRule `json:"rules"`
	Success *bool      `json:"success"`
}

// lockedPrefixes is the parsed read-back: the only prefixes an R2 survivor may
// sit under. A locked prefix is derived only from an enabled rule whose
// condition is Indefinite and which names a prefix. An Age or Date condition
// expires, a disabled rule does not hold, and an empty prefix names nothing, so
// none of them freeze a copy this run may rest on.
type lockedPrefixes struct {
	bucket   string
	prefixes []string
	// present records whether a read-back was given at all. An absent read-back
	// names no bucket, so it proves nothing and is never a bucket mismatch.
	present bool
}

func (l lockedPrefixes) checkBucket(protectBucket, storeBucket string) error {
	if !l.present {
		return nil
	}
	if protectBucket == "" || l.bucket != protectBucket {
		return fmt.Errorf("--lock-bucket %q is not the protect file's bucket %q", l.bucket, protectBucket)
	}
	if storeBucket != "" && storeBucket != protectBucket {
		return fmt.Errorf("--lock-bucket %q is not the store's bucket %q", l.bucket, storeBucket)
	}
	return nil
}

// loadLock parses a pinned read-back. success must be true when present: a
// response the service itself calls unsuccessful proves nothing. Zero usable
// rules is not an error here; it simply admits no R2 survivor.
func loadLock(src sourceFile, bucket string) (lockedPrefixes, error) {
	if bucket == "" {
		return lockedPrefixes{}, errors.New("--lock-bucket is required")
	}
	var body lockReadback
	if err := json.Unmarshal(src.data, &body); err != nil {
		return lockedPrefixes{}, fmt.Errorf("%s: %w", src.path, err)
	}
	if body.Success != nil && !*body.Success {
		return lockedPrefixes{}, fmt.Errorf("%s: the lock read-back reports success:false", src.path)
	}
	rules := body.Rules
	if body.Result != nil {
		// Both shapes at once would name two different rule sets; refuse rather
		// than pick one.
		if len(body.Rules) > 0 {
			return lockedPrefixes{}, fmt.Errorf("%s: both result.rules and rules are present", src.path)
		}
		rules = body.Result.Rules
	}
	out := lockedPrefixes{bucket: bucket, present: true}
	for _, r := range rules {
		if !r.Enabled || r.Prefix == "" || !strings.EqualFold(strings.TrimSpace(r.Condition.Type), "Indefinite") {
			continue
		}
		out.prefixes = append(out.prefixes, r.Prefix)
	}
	return out, nil
}
