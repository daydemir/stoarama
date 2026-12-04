package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
)

// keV3RegistryPrefix is the public GSS delivery registry: current.json is the live generation, and
// generations/<id>.json are the create-only registries, each naming its parent_generation.
const keV3RegistryPrefix = "datasets/global-street-scores-delivery/47/public"

// keV3Registry is the served set read from the R2 registry itself, never from an operator's file:
//   - the live generation (current.json);
//   - its parent_generation chain two deep (the rollback and the one before it);
//   - every generation registry created at or after the oldest of those three, which covers staged candidates and
//     a rollback the pin may have moved back from.
//
// Keys is the union of their files{} and assets{} keys. Digest binds current.json's ETag and the whole generations/
// listing (key, ETag, size), so any publication after the read changes it.
type keV3Registry struct {
	Live        string
	Generations []string
	Keys        map[string]bool
	Digest      string
}

type keV3RegistryBody struct {
	Generation string                          `json:"generation"`
	Parent     string                          `json:"parent_generation"`
	Files      map[string]struct{ Key string } `json:"files"`
	Assets     map[string]struct{ Key string } `json:"assets"`
}

type keV3Listed struct {
	Key, ETag string
	Size      int64
	Modified  time.Time
}

func keV3RegistryGet(ctx context.Context, c *s3.Client, bucket, key string) (keV3RegistryBody, string, error) {
	var reg keV3RegistryBody
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return reg, "", fmt.Errorf("KE V3 registry %s unreadable: %w", key, err)
	}
	defer out.Body.Close()
	raw, err := io.ReadAll(out.Body)
	if err != nil {
		return reg, "", fmt.Errorf("KE V3 registry %s unreadable: %w", key, err)
	}
	if bytes.HasPrefix(raw, []byte{0x1f, 0x8b}) {
		z, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return reg, "", fmt.Errorf("KE V3 registry %s: %w", key, err)
		}
		if raw, err = io.ReadAll(z); err != nil {
			return reg, "", fmt.Errorf("KE V3 registry %s: %w", key, err)
		}
	}
	if err := json.Unmarshal(raw, &reg); err != nil || !keV3Gen.MatchString(reg.Generation) {
		return reg, "", fmt.Errorf("KE V3 registry %s is not a generation registry (%v)", key, err)
	}
	return reg, strings.Trim(aws.ToString(out.ETag), `"`), nil
}

// keV3RegistryList lists every generations/ registry and digests the listing with current.json's ETag.
func keV3RegistryList(ctx context.Context, c *s3.Client, bucket, currentETag string) (map[string]keV3Listed, string, error) {
	listed := map[string]keV3Listed{}
	pages := s3.NewListObjectsV2Paginator(c, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(keV3RegistryPrefix + "/generations/")})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, "", fmt.Errorf("KE V3 registry listing failed: %w", err)
		}
		for _, o := range page.Contents {
			k := aws.ToString(o.Key)
			listed[k] = keV3Listed{Key: k, ETag: strings.Trim(aws.ToString(o.ETag), `"`), Size: aws.ToInt64(o.Size), Modified: aws.ToTime(o.LastModified)}
		}
	}
	keys := make([]string, 0, len(listed))
	for k := range listed {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	fmt.Fprintf(h, "current\t%s\n", currentETag)
	for _, k := range keys {
		fmt.Fprintf(h, "%s\t%s\t%d\n", k, listed[k].ETag, listed[k].Size)
	}
	return listed, hex.EncodeToString(h.Sum(nil)), nil
}

func keV3RegistryKey(generation string) string {
	return keV3RegistryPrefix + "/generations/" + generation + ".json"
}

// keV3ReadRegistry reads the served set. Any read, parse or chain failure refuses.
func keV3ReadRegistry(ctx context.Context, c *s3.Client, bucket string) (keV3Registry, error) {
	current, etag, err := keV3RegistryGet(ctx, c, bucket, keV3RegistryPrefix+"/current.json")
	if err != nil {
		return keV3Registry{}, err
	}
	listed, digest, err := keV3RegistryList(ctx, c, bucket, etag)
	if err != nil {
		return keV3Registry{}, err
	}
	bodies := map[string]keV3RegistryBody{current.Generation: current}
	chain := []string{current.Generation}
	for gen := current; len(chain) < 3; {
		if !keV3Gen.MatchString(gen.Parent) {
			return keV3Registry{}, fmt.Errorf("KE V3 registry: generation %s names no parent", gen.Generation)
		}
		parent, _, err := keV3RegistryGet(ctx, c, bucket, keV3RegistryKey(gen.Parent))
		if err != nil {
			return keV3Registry{}, err
		}
		if parent.Generation != gen.Parent {
			return keV3Registry{}, fmt.Errorf("KE V3 registry %s names generation %s", keV3RegistryKey(gen.Parent), parent.Generation)
		}
		bodies[parent.Generation], chain, gen = parent, append(chain, parent.Generation), parent
	}
	var oldest time.Time
	for _, g := range chain {
		o, ok := listed[keV3RegistryKey(g)]
		if !ok {
			return keV3Registry{}, fmt.Errorf("KE V3 registry: generation %s is not listed", g)
		}
		if oldest.IsZero() || o.Modified.Before(oldest) {
			oldest = o.Modified
		}
	}
	for k, o := range listed {
		if o.Modified.Before(oldest) {
			continue
		}
		gen := strings.TrimSuffix(strings.TrimPrefix(k, keV3RegistryPrefix+"/generations/"), ".json")
		if _, ok := bodies[gen]; ok {
			continue
		}
		body, got, err := keV3RegistryGet(ctx, c, bucket, k)
		if err != nil {
			return keV3Registry{}, err
		}
		if body.Generation != gen || got != o.ETag {
			return keV3Registry{}, fmt.Errorf("KE V3 registry %s changed while it was read", k)
		}
		bodies[gen] = body
	}
	reg := keV3Registry{Live: current.Generation, Keys: map[string]bool{}, Digest: digest}
	for gen, body := range bodies {
		reg.Generations = append(reg.Generations, gen)
		for _, f := range body.Files {
			reg.Keys[f.Key] = true
		}
		for _, a := range body.Assets {
			reg.Keys[a.Key] = true
		}
	}
	sort.Strings(reg.Generations)
	return reg, nil
}

// unchanged refuses if anything was published since the registry was read: current.json's ETag or any generations/
// registry (added, removed or rewritten).
func (r keV3Registry) unchanged(ctx context.Context, c *s3.Client, bucket string) error {
	head, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(keV3RegistryPrefix + "/current.json")})
	if err != nil {
		return fmt.Errorf("KE V3 registry: current.json unreadable: %w", err)
	}
	_, digest, err := keV3RegistryList(ctx, c, bucket, strings.Trim(aws.ToString(head.ETag), `"`))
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
