package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
)

// keV3RegistryPrefix is the public GSS delivery registry. current.json is the live generation; generations/<id>.json
// are the create-only registries that serving loads by the pin (server_global_delivery.go serves only the pinned one).
const keV3RegistryPrefix = "datasets/global-street-scores-delivery/47/public"

// keV3Registry is the one served set (phase2b-design-v3.7 §What stays 1): the files{} and assets{} keys of the
// generation the pin names, read from R2 itself at the ETag current.json carries, whose exact bytes must be
// generations/<gen>.json's. Every other generation's keys may leave once they are on V3 ("old gss versions i dont
// care"): while the publication is frozen the pin cannot move, so nothing else is served. Any read, parse or identity
// failure refuses.
type keV3Registry struct {
	Live string
	ETag string
	Keys map[string]bool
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
	ETag string
	Size int64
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
		return reg, wireRefusalOrPass("KE V3 registry "+key+" unreadable as "+want.ETag, err)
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
		// The decoder hands back a read error as its own: only its reduced cause names it, never its text.
		return reg, errors.New("KE V3 registry " + key + " is not a generation registry (" + wireNote("body", err) + ")")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		msg := "KE V3 registry " + key + " does not end with its registry"
		if err != nil {
			msg += " (" + wireNote("body", err) + ")"
		}
		return reg, errors.New(msg)
	}
	if _, err := io.Copy(io.Discard, body); err != nil || wire.n != want.Size || hex.EncodeToString(wire.h.Sum(nil)) != want.ETag {
		msg := fmt.Sprintf("KE V3 registry %s delivered %d bytes, MD5 %x, not its pinned %d, %s",
			key, wire.n, wire.h.Sum(nil), want.Size, want.ETag)
		if err != nil {
			msg += " (" + wireNote("body", err) + ")"
		}
		return reg, errors.New(msg)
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

func keV3RegistryKey(generation string) string {
	return keV3RegistryPrefix + "/generations/" + generation + ".json"
}

func keV3CurrentHead(ctx context.Context, c *s3.Client, bucket string) (keV3Listed, error) {
	head, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(keV3RegistryPrefix + "/current.json")})
	if err != nil {
		return keV3Listed{}, wireRefusalOrPass("KE V3 registry: current.json unreadable", err)
	}
	return keV3Listed{ETag: strings.Trim(aws.ToString(head.ETag), `"`), Size: aws.ToInt64(head.ContentLength)}, nil
}

// keV3ReadRegistry reads the served set: current.json at its ETag, and generations/<gen>.json of the generation it
// names, which must be the same bytes (ETag and size; both reads prove the MD5 and size of what was delivered).
func keV3ReadRegistry(ctx context.Context, c *s3.Client, bucket string) (keV3Registry, error) {
	cur, err := keV3CurrentHead(ctx, c, bucket)
	if err != nil {
		return keV3Registry{}, err
	}
	current, err := keV3RegistryGet(ctx, c, bucket, keV3RegistryPrefix+"/current.json", cur)
	if err != nil {
		return keV3Registry{}, err
	}
	body, err := keV3RegistryGet(ctx, c, bucket, keV3RegistryKey(current.Generation), cur)
	if err != nil {
		return keV3Registry{}, wireRefusalOrPass("KE V3 registry: current.json is not the immutable registry of its generation "+current.Generation, err)
	}
	reg := keV3Registry{Live: current.Generation, ETag: cur.ETag, Keys: map[string]bool{}}
	for _, m := range []map[string]keV3RegistryEntry{body.Files, body.Assets} {
		for _, e := range m {
			reg.Keys[*e.Key] = true
		}
	}
	return reg, nil
}

// unchanged refuses unless current.json still carries the ETag the served set was read at. A moved publication is our
// own refusal (wireBlocked); a failed HEAD is the driver's error, which the caller reduces.
func (r keV3Registry) unchanged(ctx context.Context, c *s3.Client, bucket string) error {
	cur, err := keV3CurrentHead(ctx, c, bucket)
	if err != nil {
		return err
	}
	if cur.ETag != r.ETag {
		return wireBlocked{msg: fmt.Sprintf("KE V3 registry: current.json is %s, not the %s this run read", cur.ETag, r.ETag)}
	}
	return nil
}

// keV3Frozen locks the pin row and then the publication_freeze row FOR SHARE NOWAIT for the rest of tx
// (ke_v3_freeze_lock: the one freeze row, frozen and complete, and the pin naming its generation) and requires that
// frozen tuple to be exactly what this run read: the registry's generation and current.json's ETag. A missing,
// duplicated or unreadable freeze row refuses; nothing stands in for it.
func keV3Frozen(ctx context.Context, tx pgx.Tx, reg keV3Registry) error {
	var gen, etag string
	if err := tx.QueryRow(ctx, "SELECT generation, current_etag FROM ke_v3_freeze_lock()").Scan(&gen, &etag); err != nil {
		// The row, its locks or the pin could not be read: the function's own text stays out of a refusal that can
		// reach a ledger row, so only its SQLSTATE does. A missing table, a missing row and a busy row are all
		// "unproven": nothing names which relation the server was looking for.
		return wireRefusal("KE V3 refused: publication freeze unproven", err)
	}
	if gen != reg.Live || etag != reg.ETag {
		return wireBlocked{msg: fmt.Sprintf("KE V3 refused: the freeze names generation %s at current.json %s, the registry read %s at %s", gen, etag, reg.Live, reg.ETag)}
	}
	return nil
}
