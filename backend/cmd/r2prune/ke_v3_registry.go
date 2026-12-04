package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// keV3RegistryPrefix is the public GSS delivery registry. current.json is the live generation. generations/<id>.json
// are the create-only registries that serving loads by the pin. archive/current-<id>.json is each current.json a swap
// replaced.
const keV3RegistryPrefix = "datasets/global-street-scores-delivery/47/public"

// keV3RegistryTries bounds the reads of one registry object.
const keV3RegistryTries = 3

var (
	keV3RegistryName = regexp.MustCompile(`^` + regexp.QuoteMeta(keV3RegistryPrefix) + `/generations/([a-f0-9]{32})\.json$`)
	keV3ArchiveName  = regexp.MustCompile(`^` + regexp.QuoteMeta(keV3RegistryPrefix) + `/archive/current-([a-f0-9]{32})\.json$`)
)

// keV3Registry is the served set, read from the R2 registry itself and never from an operator's file. It is the union
// of the files{} and assets{} keys of EVERY generation registry R2 holds: live, rollback, staged and historical alike.
// Phase 1 does not try to tell them apart. Any read, parse or identity failure refuses.
//
// Digest binds current.json (ETag, size) and the whole generations/ listing (key, ETag, size, LastModified), so any
// publication after the read changes it.
type keV3Registry struct {
	Live        string
	Generations int
	Keys        map[string]bool
	Digest      string
}

type keV3RegistryEntry struct {
	Key *string `json:"key"`
}

type keV3RegistryBody struct {
	Generation string                       `json:"generation"`
	Parent     string                       `json:"parent_generation"`
	Files      map[string]keV3RegistryEntry `json:"files"`
	Assets     map[string]keV3RegistryEntry `json:"assets"`
}

type keV3Listed struct {
	ETag     string
	Size     int64
	Modified time.Time
}

// keV3Wire counts and MD5-hashes the bytes a GET actually delivered.
type keV3Wire struct {
	r io.Reader
	n int64
	h hash.Hash
}

func (w *keV3Wire) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	w.n += int64(n)
	w.h.Write(p[:n])
	return n, err
}

// keV3RegistryGet reads one registry, If-Match its pinned ETag, and requires the bytes delivered to be exactly its
// pinned size and MD5 (registries are single-part, so the ETag is the MD5). The body must be ONE JSON value
// (optionally gzip, read to EOF so the checksum is proven). A registry must name a
// generation, a non-empty files{} and an assets{}, and every entry must have a non-empty key.
func keV3RegistryGet(ctx context.Context, c *s3.Client, bucket, key string, want keV3Listed) (keV3RegistryBody, error) {
	var reg keV3RegistryBody
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfMatch: aws.String(`"` + want.ETag + `"`)})
	if err != nil {
		return reg, fmt.Errorf("KE V3 registry %s unreadable as %s: %w", key, want.ETag, err)
	}
	defer out.Body.Close()
	wire := &keV3Wire{r: out.Body, h: md5.New()}
	body := bufio.NewReader(wire)
	var r io.Reader = body
	if magic, _ := body.Peek(2); len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		z, err := gzip.NewReader(body)
		if err != nil {
			return reg, fmt.Errorf("KE V3 registry %s: %w", key, err)
		}
		defer z.Close()
		r = z
	}
	dec := json.NewDecoder(r)
	if err := dec.Decode(&reg); err != nil {
		return reg, fmt.Errorf("KE V3 registry %s is not a generation registry: %w", key, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return reg, fmt.Errorf("KE V3 registry %s does not end with its registry (%v)", key, err)
	}
	if _, err := io.Copy(io.Discard, body); err != nil || wire.n != want.Size || hex.EncodeToString(wire.h.Sum(nil)) != want.ETag {
		return reg, fmt.Errorf("KE V3 registry %s delivered %d bytes, MD5 %x, not its pinned %d, %s (%v)", key, wire.n, wire.h.Sum(nil), want.Size, want.ETag, err)
	}
	if !keV3Gen.MatchString(reg.Generation) || len(reg.Files) == 0 || reg.Assets == nil {
		return reg, fmt.Errorf("KE V3 registry %s is not a complete generation registry", key)
	}
	for _, m := range []map[string]keV3RegistryEntry{reg.Files, reg.Assets} {
		for name, e := range m {
			if e.Key == nil || *e.Key == "" {
				return reg, fmt.Errorf("KE V3 registry %s: entry %q names no key", key, name)
			}
		}
	}
	return reg, nil
}

// keV3RegistryListPrefix lists one registry prefix in full. Every object must be a well-formed name with an ETag, a
// size and a timestamp. A truncated page with no objects, or with no or a repeated continuation token, refuses.
func keV3RegistryListPrefix(ctx context.Context, c *s3.Client, bucket, prefix string, name *regexp.Regexp) (map[string]keV3Listed, error) {
	listed := map[string]keV3Listed{}
	in := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	tokens := map[string]bool{}
	for {
		page, err := c.ListObjectsV2(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("KE V3 registry listing of %s failed: %w", prefix, err)
		}
		next := aws.ToString(page.NextContinuationToken)
		if aws.ToBool(page.IsTruncated) && (len(page.Contents) == 0 || next == "" || tokens[next]) {
			return nil, fmt.Errorf("KE V3 registry listing of %s is truncated with no way on", prefix)
		}
		tokens[next] = true
		for _, o := range page.Contents {
			k := aws.ToString(o.Key)
			l := keV3Listed{ETag: strings.Trim(aws.ToString(o.ETag), `"`), Size: aws.ToInt64(o.Size), Modified: aws.ToTime(o.LastModified)}
			if _, dup := listed[k]; dup || !name.MatchString(k) || l.ETag == "" || l.Size <= 0 || l.Modified.IsZero() {
				return nil, fmt.Errorf("KE V3 registry listing of %s has a malformed entry %q", prefix, k)
			}
			listed[k] = l
		}
		if !aws.ToBool(page.IsTruncated) {
			return listed, nil
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

// keV3RegistryList lists every generations/ registry and archive/ current, and digests both listings with
// current.json's identity.
func keV3RegistryList(ctx context.Context, c *s3.Client, bucket string, current keV3Listed) (listed, archived map[string]keV3Listed, digest string, err error) {
	if listed, err = keV3RegistryListPrefix(ctx, c, bucket, keV3RegistryPrefix+"/generations/", keV3RegistryName); err != nil {
		return nil, nil, "", err
	}
	if archived, err = keV3RegistryListPrefix(ctx, c, bucket, keV3RegistryPrefix+"/archive/", keV3ArchiveName); err != nil {
		return nil, nil, "", err
	}
	h := sha256.New()
	fmt.Fprintf(h, "current\t%s\t%d\n", current.ETag, current.Size)
	for _, m := range []map[string]keV3Listed{listed, archived} {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(h, "%s\t%s\t%d\t%s\n", k, m[k].ETag, m[k].Size, m[k].Modified.UTC().Format(time.RFC3339Nano))
		}
	}
	return listed, archived, hex.EncodeToString(h.Sum(nil)), nil
}

func keV3RegistryKey(generation string) string {
	return keV3RegistryPrefix + "/generations/" + generation + ".json"
}

func keV3CurrentHead(ctx context.Context, c *s3.Client, bucket string) (keV3Listed, error) {
	head, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(keV3RegistryPrefix + "/current.json")})
	if err != nil {
		return keV3Listed{}, fmt.Errorf("KE V3 registry: current.json unreadable: %w", err)
	}
	return keV3Listed{ETag: strings.Trim(aws.ToString(head.ETag), `"`), Size: aws.ToInt64(head.ContentLength)}, nil
}

// keV3ReadRegistry reads the served set: every listed generation registry, each pinned to its listed identity.
// current.json must be byte-identical (ETag and size) to generations/<live>.json, which is what serving loads.
// The live generation's parent (the rollback) must be a listed generation, and every archived current-<id>.json
// byte-identical (ETag and size) to its listed generation.
func keV3ReadRegistry(ctx context.Context, c *s3.Client, bucket string) (keV3Registry, error) {
	cur, err := keV3CurrentHead(ctx, c, bucket)
	if err != nil {
		return keV3Registry{}, err
	}
	current, err := keV3RegistryGet(ctx, c, bucket, keV3RegistryPrefix+"/current.json", cur)
	if err != nil {
		return keV3Registry{}, err
	}
	listed, archived, digest, err := keV3RegistryList(ctx, c, bucket, cur)
	if err != nil {
		return keV3Registry{}, err
	}
	if live, ok := listed[keV3RegistryKey(current.Generation)]; !ok || live.ETag != cur.ETag || live.Size != cur.Size {
		return keV3Registry{}, fmt.Errorf("KE V3 registry: current.json is not the immutable registry of its generation %s", current.Generation)
	}
	if _, ok := listed[keV3RegistryKey(current.Parent)]; !ok {
		return keV3Registry{}, fmt.Errorf("KE V3 registry: live generation %s's rollback %q is not a listed generation", current.Generation, current.Parent)
	}
	for k, a := range archived {
		gen := keV3ArchiveName.FindStringSubmatch(k)[1]
		if g, ok := listed[keV3RegistryKey(gen)]; !ok || g.ETag != a.ETag || g.Size != a.Size {
			return keV3Registry{}, fmt.Errorf("KE V3 registry: once-current generation %s is not its listed registry", gen)
		}
	}
	reg := keV3Registry{Live: current.Generation, Generations: len(listed), Keys: map[string]bool{}, Digest: digest}
	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(16)
	for k, o := range listed {
		g.Go(func() error {
			// A body stream cut mid-read is retried; every attempt must still be the listed object.
			body, err := keV3RegistryGet(gctx, c, bucket, k, o)
			for try := 1; err != nil && try < keV3RegistryTries && gctx.Err() == nil; try++ {
				body, err = keV3RegistryGet(gctx, c, bucket, k, o)
			}
			if err != nil {
				return err
			}
			if gen := keV3RegistryName.FindStringSubmatch(k)[1]; body.Generation != gen {
				return fmt.Errorf("KE V3 registry %s names generation %s", k, body.Generation)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, m := range []map[string]keV3RegistryEntry{body.Files, body.Assets} {
				for _, e := range m {
					reg.Keys[*e.Key] = true
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return keV3Registry{}, err
	}
	return reg, nil
}

// unchanged refuses if anything was published since the registry was read: current.json, or any generations/ or
// archive/ object added, removed, rewritten or re-stamped.
func (r keV3Registry) unchanged(ctx context.Context, c *s3.Client, bucket string) error {
	cur, err := keV3CurrentHead(ctx, c, bucket)
	if err != nil {
		return err
	}
	_, _, digest, err := keV3RegistryList(ctx, c, bucket, cur)
	if err != nil {
		return err
	}
	if digest != r.Digest {
		return errors.New("KE V3 registry: a generation was published since this run read the served set")
	}
	return nil
}

// keV3PinIs locks the public pin row FOR SHARE NOWAIT for the rest of tx and requires it to be the registry's live
// generation. Every pin write (the compare-and-set and the Best-14 cutover) updates that row, so serving cannot move
// before tx ends.
func keV3PinIs(ctx context.Context, tx pgx.Tx, live string) error {
	var pin string
	if err := tx.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin WHERE singleton FOR SHARE NOWAIT").Scan(&pin); err != nil {
		return errors.New("KE V3 blocked: the public generation pin is busy or missing")
	}
	if pin != live {
		return fmt.Errorf("KE V3 refused: the public pin is %s, but the R2 registry's current generation is %s", pin, live)
	}
	return nil
}
