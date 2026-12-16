package stored

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Slug identifies a hosted R2 dataset. Strict typed enum for supported datasets.
type Slug string

const (
	SlugGlobalStreetScores Slug = "global-street-scores"
)

// ValidSlug parses and validates a stored dataset slug.
func ValidSlug(raw string) (Slug, bool) {
	switch Slug(strings.TrimSpace(raw)) {
	case SlugGlobalStreetScores:
		return SlugGlobalStreetScores, true
	default:
		return "", false
	}
}

// BillingState is the strict enum for a stored dataset's billing lifecycle.
type BillingState string

const (
	BillingUnscheduled BillingState = "unscheduled"
	BillingScheduled   BillingState = "scheduled"
	BillingActive      BillingState = "active"
)

// DefaultRateCentsPerTBMonth is $20.00 / TB-month (decimal TB = 1e12 bytes).
const DefaultRateCentsPerTBMonth = 2000

// BytesPerGB is decimal gigabytes (1e9), matching R2 and $20/TB-mo = 2c/GB-mo.
const BytesPerGB = 1_000_000_000

// View is the canonical API/CLI representation of one org's stored R2 dataset.
type View struct {
	Slug                Slug         `json:"slug"`
	AccountID           int64        `json:"account_id"`
	Title               string       `json:"title"`
	PagePath            string       `json:"page_path"`
	FilesPath           string       `json:"files_path"`
	Generation          string       `json:"generation"`
	PinMatches          bool         `json:"pin_matches"`
	StoredBytes         int64        `json:"stored_bytes"`
	StoredGB            int64        `json:"stored_gb"`
	StoredTB            float64      `json:"stored_tb"`
	FileCount           int          `json:"file_count"`
	RecordingCount      int          `json:"recording_count"`
	RecordingIDs        []int64      `json:"recording_ids"`
	MeasuredAt          time.Time    `json:"measured_at"`
	RateCentsPerTBMonth int          `json:"rate_cents_per_tb_month"`
	MonthlyAmountCents  int64        `json:"monthly_amount_cents"`
	BillingState        BillingState `json:"billing_state"`
	BillingStartsAt     *time.Time   `json:"billing_starts_at,omitempty"`
}

// ComputeBillingState returns the strict billing state for a given timestamp.
func ComputeBillingState(startsAt *time.Time, now time.Time) BillingState {
	if startsAt == nil {
		return BillingUnscheduled
	}
	if now.UTC().Before(startsAt.UTC()) {
		return BillingScheduled
	}
	return BillingActive
}

// BilledGB returns ceil(storedBytes / 1e9).
func BilledGB(storedBytes int64) int64 {
	if storedBytes <= 0 {
		return 0
	}
	return (storedBytes + BytesPerGB - 1) / BytesPerGB
}

// MonthlyAmountCents computes the exact monthly price in cents for storedBytes
// at rateCentsPerTBMonth (decimal GB rounding: ceil(bytes/1e9) * rate/1000).
func MonthlyAmountCents(storedBytes int64, rateCentsPerTBMonth int) int64 {
	if storedBytes <= 0 || rateCentsPerTBMonth <= 0 {
		return 0
	}
	gb := BilledGB(storedBytes)
	return int64(math.Round(float64(gb) * float64(rateCentsPerTBMonth) / 1000.0))
}

// RegistryObject is the minimal object entry inside a published GSS registry JSON.
type RegistryObject struct {
	Key         string `json:"key"`
	SizeBytes   int64  `json:"size_bytes"`
	RecordingID int64  `json:"recording_id,omitempty"`
	Verified    bool   `json:"verified"`
}

// RegistrySnapshot is the minimal structure needed to measure a published registry.
type RegistrySnapshot struct {
	SchemaVersion int                       `json:"schema_version"`
	AccountID     int64                     `json:"account_id"`
	Generation    string                    `json:"generation"`
	RecordingIDs  []int64                   `json:"recording_ids"`
	Assets        map[string]RegistryObject `json:"assets"`
	Files         map[string]RegistryObject `json:"files"`
}

// Measurement holds the exact unique-object byte/file/recording totals for a registry.
type Measurement struct {
	StoredBytes  int64
	FileCount    int
	RecordingIDs []int64
}

// ParseAndMeasureRegistry decodes plain or gzipped registry JSON and computes
// unique object bytes across Files + Assets, rejecting invalid/unverified entries.
func ParseAndMeasureRegistry(raw []byte, expectedAccountID int64) (Measurement, error) {
	if len(raw) >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
		gz, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return Measurement{}, fmt.Errorf("gunzip registry: %w", err)
		}
		defer gz.Close()
		var errRead error
		raw, errRead = io.ReadAll(io.LimitReader(gz, 256<<20))
		if errRead != nil {
			return Measurement{}, fmt.Errorf("read gunzipped registry: %w", errRead)
		}
	}
	var reg RegistrySnapshot
	if err := json.Unmarshal(raw, &reg); err != nil {
		return Measurement{}, fmt.Errorf("decode registry: %w", err)
	}
	if reg.SchemaVersion != 1 {
		return Measurement{}, fmt.Errorf("unsupported registry schema_version %d", reg.SchemaVersion)
	}
	if expectedAccountID > 0 && reg.AccountID != expectedAccountID {
		return Measurement{}, fmt.Errorf("registry account_id %d does not match expected %d", reg.AccountID, expectedAccountID)
	}
	seenKeys := make(map[string]int64, len(reg.Files)+len(reg.Assets))
	addObj := func(o RegistryObject) error {
		if o.Key == "" || o.SizeBytes <= 0 || !o.Verified {
			return fmt.Errorf("invalid or unverified registry object %q", o.Key)
		}
		if prev, ok := seenKeys[o.Key]; ok {
			if prev != o.SizeBytes {
				return fmt.Errorf("conflicting size for key %q: %d vs %d", o.Key, prev, o.SizeBytes)
			}
			return nil
		}
		seenKeys[o.Key] = o.SizeBytes
		return nil
	}
	for _, o := range reg.Assets {
		if err := addObj(o); err != nil {
			return Measurement{}, err
		}
	}
	for _, o := range reg.Files {
		if err := addObj(o); err != nil {
			return Measurement{}, err
		}
	}
	if len(reg.Files) == 0 {
		return Measurement{}, errors.New("registry has zero files")
	}
	var totalBytes int64
	for _, sz := range seenKeys {
		totalBytes += sz
	}
	recSet := make(map[int64]struct{}, len(reg.RecordingIDs))
	for _, id := range reg.RecordingIDs {
		if id > 0 {
			recSet[id] = struct{}{}
		}
	}
	for _, o := range reg.Files {
		if o.RecordingID > 0 {
			recSet[o.RecordingID] = struct{}{}
		}
	}
	recs := make([]int64, 0, len(recSet))
	for id := range recSet {
		recs = append(recs, id)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i] < recs[j] })
	if len(recs) == 0 {
		return Measurement{}, errors.New("registry has zero recordings")
	}
	return Measurement{
		StoredBytes:  totalBytes,
		FileCount:    len(reg.Files),
		RecordingIDs: recs,
	}, nil
}

// Querier abstracts *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// LoadForAccount loads all stored datasets belonging to accountID, decorated
// with live pin-match status and billing calculations at now.
func LoadForAccount(ctx context.Context, q Querier, accountID int64, now time.Time) ([]View, error) {
	return loadDatasets(ctx, q, `WHERE d.account_id = $1`, []any{accountID}, now)
}

// LoadBySlug loads one stored dataset by slug. Returns pgx.ErrNoRows if absent.
func LoadBySlug(ctx context.Context, q Querier, slug Slug, now time.Time) (View, error) {
	items, err := loadDatasets(ctx, q, `WHERE d.slug = $1`, []any{string(slug)}, now)
	if err != nil {
		return View{}, err
	}
	if len(items) == 0 {
		return View{}, pgx.ErrNoRows
	}
	return items[0], nil
}

func loadDatasets(ctx context.Context, q Querier, where string, args []any, now time.Time) ([]View, error) {
	rows, err := q.Query(ctx, `
		SELECT d.slug, d.account_id, d.title, d.generation, d.stored_bytes, d.file_count,
		       d.measured_at, d.rate_cents_per_tb_month, d.billing_starts_at,
		       COALESCE((SELECT p.generation FROM gss_public_generation_pin p LIMIT 1), '') AS pinned_gen,
		       COALESCE(ARRAY(SELECT r.recording_id FROM stored_dataset_recordings r WHERE r.slug = d.slug ORDER BY r.recording_id), '{}'::bigint[]) AS rec_ids
		FROM stored_datasets d
		`+where+`
		ORDER BY d.slug
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("query stored_datasets: %w", err)
	}
	defer rows.Close()

	out := make([]View, 0)
	for rows.Next() {
		var (
			slugRaw   string
			v         View
			pinnedGen string
		)
		if err := rows.Scan(
			&slugRaw, &v.AccountID, &v.Title, &v.Generation, &v.StoredBytes, &v.FileCount,
			&v.MeasuredAt, &v.RateCentsPerTBMonth, &v.BillingStartsAt,
			&pinnedGen, &v.RecordingIDs,
		); err != nil {
			return nil, fmt.Errorf("scan stored_dataset: %w", err)
		}
		v.Slug = Slug(slugRaw)
		v.PagePath = "/stored/" + slugRaw
		v.FilesPath = "/stored/" + slugRaw + "/files"
		v.PinMatches = pinnedGen != "" && v.Generation == pinnedGen
		v.StoredGB = BilledGB(v.StoredBytes)
		v.StoredTB = math.Round(float64(v.StoredBytes)/1e10) / 100.0
		v.RecordingCount = len(v.RecordingIDs)
		v.BillingState = ComputeBillingState(v.BillingStartsAt, now)
		v.MonthlyAmountCents = MonthlyAmountCents(v.StoredBytes, v.RateCentsPerTBMonth)
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SyncInput carries the validated inputs to atomically upsert a stored dataset.
type SyncInput struct {
	Slug                Slug
	AccountID           int64
	Title               string
	Generation          string
	Measurement         Measurement
	RateCentsPerTBMonth int
	BillingStartsAt     *time.Time
	SetBillingStartsAt  bool
}

// SyncTx upserts stored_datasets and replaces stored_dataset_recordings inside tx,
// failing fast if any recording is missing or owned by a different account.
func SyncTx(ctx context.Context, tx pgx.Tx, in SyncInput) error {
	var badCount int
	if err := tx.QueryRow(ctx, `
		SELECT count(*)
		FROM unnest($1::bigint[]) AS req(id)
		LEFT JOIN recordings r ON r.id = req.id
		WHERE r.id IS NULL OR r.account_id <> $2
	`, in.Measurement.RecordingIDs, in.AccountID).Scan(&badCount); err != nil {
		return fmt.Errorf("verify recording ownership: %w", err)
	}
	if badCount > 0 {
		return fmt.Errorf("%d recording(s) missing or not owned by account %d", badCount, in.AccountID)
	}

	if in.SetBillingStartsAt {
		_, err := tx.Exec(ctx, `
			INSERT INTO stored_datasets(
				slug, account_id, title, generation, stored_bytes, file_count,
				measured_at, rate_cents_per_tb_month, billing_starts_at, updated_at
			) VALUES ($1,$2,$3,$4,$5,$6,now(),$7,$8,now())
			ON CONFLICT (slug) DO UPDATE SET
				account_id = EXCLUDED.account_id,
				title = EXCLUDED.title,
				generation = EXCLUDED.generation,
				stored_bytes = EXCLUDED.stored_bytes,
				file_count = EXCLUDED.file_count,
				measured_at = EXCLUDED.measured_at,
				rate_cents_per_tb_month = EXCLUDED.rate_cents_per_tb_month,
				billing_starts_at = EXCLUDED.billing_starts_at,
				updated_at = now()
		`, string(in.Slug), in.AccountID, in.Title, in.Generation, in.Measurement.StoredBytes, in.Measurement.FileCount, in.RateCentsPerTBMonth, in.BillingStartsAt)
		if err != nil {
			return fmt.Errorf("upsert stored_datasets: %w", err)
		}
	} else {
		_, err := tx.Exec(ctx, `
			INSERT INTO stored_datasets(
				slug, account_id, title, generation, stored_bytes, file_count,
				measured_at, rate_cents_per_tb_month, updated_at
			) VALUES ($1,$2,$3,$4,$5,$6,now(),$7,now())
			ON CONFLICT (slug) DO UPDATE SET
				account_id = EXCLUDED.account_id,
				title = EXCLUDED.title,
				generation = EXCLUDED.generation,
				stored_bytes = EXCLUDED.stored_bytes,
				file_count = EXCLUDED.file_count,
				measured_at = EXCLUDED.measured_at,
				rate_cents_per_tb_month = EXCLUDED.rate_cents_per_tb_month,
				updated_at = now()
		`, string(in.Slug), in.AccountID, in.Title, in.Generation, in.Measurement.StoredBytes, in.Measurement.FileCount, in.RateCentsPerTBMonth)
		if err != nil {
			return fmt.Errorf("upsert stored_datasets: %w", err)
		}
	}

	if _, err := tx.Exec(ctx, `DELETE FROM stored_dataset_recordings WHERE slug = $1`, string(in.Slug)); err != nil {
		return fmt.Errorf("clear stored_dataset_recordings: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO stored_dataset_recordings(slug, recording_id)
		SELECT $1, id FROM unnest($2::bigint[]) AS t(id)
	`, string(in.Slug), in.Measurement.RecordingIDs); err != nil {
		return fmt.Errorf("insert stored_dataset_recordings: %w", err)
	}
	return nil
}
