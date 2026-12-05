package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
)

const gen3PublisherSHA = "3f76da1f34dbe51bcb4796a1fef5ad33d441917e2dc4134808824c056ff340c7"

const gssRegistryPrefix = "datasets/global-street-scores-delivery/47/public/"

// Take the actual deployed stage/swap/rollback publication mutex, not a
// separate convention. Keep it held through external proof and DB commit.
func acquireGen3GSSLock(root string) (func(), error) {
	path := filepath.Join(root, "generation.lock")
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("GSS publication mutex unavailable")
	}
	release := func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); _ = f.Close() }
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, errors.New("GSS publication mutex identity invalid")
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("GSS publication in flight")
	}
	now, err := os.Lstat(path)
	if err != nil || !os.SameFile(st, now) {
		release()
		return nil, errors.New("GSS publication mutex replaced")
	}
	body, err := os.ReadFile(filepath.Join(root, "generation-transition.json"))
	if os.IsNotExist(err) {
		return release, nil
	}
	if err != nil {
		release()
		return nil, errors.New("GSS publication transition evidence unavailable")
	}
	var state map[string]json.RawMessage
	if json.Unmarshal(body, &state) != nil || len(state) != 4 || string(state["pending"]) != "null" {
		release()
		return nil, errors.New("GSS publication transition unresolved")
	}
	for _, field := range []string{"attempt", "parent", "candidate"} {
		var id string
		if json.Unmarshal(state[field], &id) != nil || !gen3GenerationID(id) {
			release()
			return nil, errors.New("GSS publication transition identity malformed")
		}
	}
	return release, nil
}
func gen3GenerationID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

type gen3RegistryProof struct {
	LiveRegistrySHA, RollbackRegistrySHA, ExternalSnapshotSHA string
}

func gen3SameBase(a, b gen3GSS) bool {
	return a.LoadID == b.LoadID && a.Generations == b.Generations && a.Live == b.Live && a.Rollback == b.Rollback
}

type gen3OldPart struct {
	ID       int64
	Key, SHA string
	Size     int64
}

func gen3RegistryExcludesParts(snapshot api.DeliveryKeepSnapshot, parts []gen3OldPart) error {
	for _, p := range parts {
		if _, ok := snapshot.OutputDependencies[p.ID]; ok {
			return errors.New("live or rollback assembly depends on predecessor output")
		}
		if _, ok := snapshot.Objects[p.Key]; ok {
			return errors.New("live or rollback registry directly names predecessor output")
		}
		for _, o := range snapshot.Objects {
			if o.SHA256 == p.SHA && o.Size == p.Size {
				return errors.New("live or rollback registry aliases predecessor bytes")
			}
		}
	}
	return nil
}
func gen3ExternalProof(ctx context.Context, pool *pgxpool.Pool, c *r2.Client, predecessor int64) (gen3GSS, error) {
	g, err := gen3GSSState(ctx, pool)
	if err != nil {
		return g, err
	}
	if !gen3GenerationID(g.Live) || !gen3GenerationID(g.Rollback) {
		return g, errors.New("GSS live or rollback identity invalid")
	}
	var liveSHA, rollbackSHA string
	var liveSize, rollbackSize int64
	if err := pool.QueryRow(ctx, `SELECT objects->($2::text)->>'sha256',(objects->($2::text)->>'size_bytes')::bigint,
 objects->($3::text)->>'sha256',(objects->($3::text)->>'size_bytes')::bigint FROM nas_cleanup_gss_generation_indexes WHERE generations_sha256=$1`,
		g.Generations, g.Live, g.Rollback).Scan(&liveSHA, &liveSize, &rollbackSHA, &rollbackSize); err != nil {
		return g, errors.New("GSS exact live/rollback index unavailable")
	}
	strict := c.StrictCollationGen3Read()
	live, err := api.ReadPublicDeliveryKeep(ctx, strict)
	if err != nil {
		return g, fmt.Errorf("exact live registry: %w", err)
	}
	rollback, err := api.ReadPinnedDeliveryKeep(ctx, strict, g.Rollback)
	if err != nil {
		return g, fmt.Errorf("exact rollback registry: %w", err)
	}
	current, liveReg, rollReg := live.Objects[gssRegistryPrefix+"current.json"], live.Objects[gssRegistryPrefix+"generations/"+g.Live+".json"], rollback.Objects[gssRegistryPrefix+"generations/"+g.Rollback+".json"]
	if live.PublicGeneration != g.Live || rollback.PublicGeneration != g.Rollback || current.SHA256 != liveSHA || liveReg.SHA256 != liveSHA || rollReg.SHA256 != rollbackSHA || current.Size != liveSize || liveReg.Size != liveSize || rollReg.Size != rollbackSize {
		return g, errors.New("external current, live, rollback registry and completed DB index differ")
	}
	rows, err := pool.Query(ctx, `SELECT id,object_key,sha256,size_bytes FROM recording_collation_outputs WHERE collation_hour_id=$1 ORDER BY id`, predecessor)
	if err != nil {
		return g, err
	}
	parts := []gen3OldPart{}
	for rows.Next() {
		var p gen3OldPart
		if err := rows.Scan(&p.ID, &p.Key, &p.SHA, &p.Size); err != nil {
			rows.Close()
			return g, err
		}
		parts = append(parts, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return g, err
	}
	if err := gen3RegistryExcludesParts(live, parts); err != nil {
		return g, err
	}
	if err := gen3RegistryExcludesParts(rollback, parts); err != nil {
		return g, err
	}
	// The dependency-aware publisher cannot safely swap or roll back unless
	// both actual registries' complete assembly-input holds are imported.
	if err := api.RequireDeliveryOutputDependencies(ctx, pool, live.OutputDependencies); err != nil {
		return g, fmt.Errorf("live dependency hold proof: %w", err)
	}
	if err := api.RequireDeliveryOutputDependencies(ctx, pool, rollback.OutputDependencies); err != nil {
		return g, fmt.Errorf("rollback dependency hold proof: %w", err)
	}

	// Both snapshot digests include exact registry bytes, supporting assets,
	// direct object identity, and the complete assembly dependency map.
	raw, _ := json.Marshal(struct {
		Live, Rollback string
		Parts          []gen3OldPart
	}{live.SHA256, rollback.SHA256, parts})
	g.Proof = gen3RegistryProof{LiveRegistrySHA: liveSHA, RollbackRegistrySHA: rollbackSHA, ExternalSnapshotSHA: gen3Digest(raw)}
	// Recheck actual DB pin/roster after all external reads. The approval and
	// registration SQL guards repeat this state under their own NOWAIT locks.
	fresh, err := gen3GSSState(ctx, pool)
	if err != nil || !gen3SameBase(g, fresh) {
		return g, errors.New("GSS roster changed during exact external proof")
	}
	return g, nil
}
