package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The migration pins the actual pre-range cohort, not any arbitrary blocked
// item. This CLI additionally pins the operator-reviewed missing subset file.
func recoverNASR2ServedPartials(ctx context.Context, pool *pgxpool.Pool, input, sha, result string, apply bool) error {
	if !r2RetireLowerHex64(sha) || !r2RetireLowerHex64(result) || input == "" {
		return errors.New("recover-served-partials requires --input, --sha256 and --check-result-sha256")
	}
	body, err := os.ReadFile(input)
	if err != nil || len(body) > 4096 {
		return errors.New("invalid exact recovery input")
	}
	sum := sha256.Sum256(body)
	if hex.EncodeToString(sum[:]) != sha {
		return errors.New("partial recovery manifest SHA differs")
	}
	var ids []int64
	if json.Unmarshal(body, &ids) != nil || len(ids) == 0 || len(ids) > 28 || !slices.IsSorted(ids) {
		return errors.New("sorted exact missing item IDs required")
	}
	for i, id := range ids {
		if id <= 0 || i > 0 && id == ids[i-1] {
			return errors.New("duplicate or invalid recovery item ID")
		}
	}
	var n int
	if err = pool.QueryRow(ctx, `SELECT nas_r2_copy_recover_served_partials($1,$2,$3,$4)`, ids, sha, result, apply).Scan(&n); err != nil {
		return err
	}
	if n != len(ids) {
		return errors.New("recovery count differs")
	}
	fmt.Printf("served_partial_recovery=%d applied=%t\n", n, apply)
	return nil
}
