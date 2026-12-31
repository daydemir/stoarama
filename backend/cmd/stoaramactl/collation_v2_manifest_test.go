package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/r2"
)

func TestFetchCollationManifestRace(t *testing.T) {
	notFound := &smithy.GenericAPIError{Code: "NoSuchKey"}
	boom := errors.New("connection reset")
	ctx := context.Background()
	for name, tc := range map[string]struct {
		gets      []error
		exists    bool
		existsErr error
		wantFound bool
		wantErr   bool
		wantGetsN int
	}{
		"present":                 {gets: []error{nil}, wantFound: true, wantGetsN: 1},
		"absent":                  {gets: []error{notFound}, exists: false, wantGetsN: 1},
		"appears after 404":       {gets: []error{notFound, nil}, exists: true, wantFound: true, wantGetsN: 2},
		"still 404 after head":    {gets: []error{notFound, notFound}, exists: true, wantGetsN: 2},
		"transient then present":  {gets: []error{boom, nil}, exists: true, wantFound: true, wantGetsN: 2},
		"persistent read failure": {gets: []error{boom, boom}, exists: true, wantErr: true, wantGetsN: 2},
		"exists check fails":      {gets: []error{notFound}, existsErr: boom, wantErr: true, wantGetsN: 1},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			get := func(context.Context, string) ([]byte, error) {
				err := tc.gets[calls]
				calls++
				if err != nil {
					return nil, err
				}
				return []byte(`{}`), nil
			}
			exists := func(context.Context, string) (bool, error) { return tc.exists, tc.existsErr }
			body, found, err := fetchCollationManifest(ctx, "k", get, exists)
			if (err != nil) != tc.wantErr || found != tc.wantFound || calls != tc.wantGetsN {
				t.Fatalf("found=%v err=%v gets=%d, want found=%v err=%v gets=%d", found, err, calls, tc.wantFound, tc.wantErr, tc.wantGetsN)
			}
			if found && string(body) != `{}` {
				t.Fatalf("body=%q", body)
			}
		})
	}
}

func TestVerifyCollationOutputHeadsBoundedAndExact(t *testing.T) {
	outputs := make([]collation.Output, 24)
	for i := range outputs {
		outputs[i] = collation.Output{Part: i + 1, ObjectKey: fmt.Sprintf("part-%d", i+1), SizeBytes: int64(i + 1)}
	}
	for _, bad := range []string{"", "missing", "size"} {
		t.Run(fmt.Sprintf("bad=%s", bad), func(t *testing.T) {
			var active, peak, calls atomic.Int32
			err := verifyCollationOutputHeads(context.Background(), "manifest", outputs, func(_ context.Context, key string) (r2.ObjectHead, error) {
				n := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); n > old; old = peak.Load() {
					if peak.CompareAndSwap(old, n) {
						break
					}
				}
				calls.Add(1)
				time.Sleep(5 * time.Millisecond)
				var part int
				if _, err := fmt.Sscanf(key, "part-%d", &part); err != nil {
					return r2.ObjectHead{}, err
				}
				if part == 9 && bad == "missing" {
					return r2.ObjectHead{}, errors.New("not found")
				}
				size := int64(part)
				if part == 9 && bad == "size" {
					size++
				}
				return r2.ObjectHead{SizeBytes: size}, nil
			})
			if (err != nil) != (bad != "") || calls.Load() != int32(len(outputs)) || peak.Load() > 8 || peak.Load() < 2 {
				t.Fatalf("err=%v calls=%d peak=%d", err, calls.Load(), peak.Load())
			}
		})
	}
}
