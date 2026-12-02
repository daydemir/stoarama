package api

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/util"
)

// Serving GSS delivery from the NAS (docs/NAS_DELIVERY_SERVE.md). The API
// holds the one switch and the relay settings and computes the name map: each
// file the live generation serves, by delivery path, with the NAS paths that
// may hold it. The NAS checks those paths itself and serves read-only.

const nasDeliveryServeConnectionID = 13

type nasDeliveryRelay struct {
	Addr  string `json:"addr"`
	Token string `json:"token"`
}

type nasDeliveryServeResponse struct {
	Mode  config.NASDeliveryServeMode `json:"mode"`
	Relay *nasDeliveryRelay           `json:"relay,omitempty"`
}

// NASDeliveryServed is one file a delivery generation serves.
type NASDeliveryServed struct {
	Key       string
	Path      string
	SHA256    string
	SizeBytes int64
}

// NASDeliveryFile is one map entry: a served file and the NAS paths (relative
// to the NAS clips root) that may hold it. NASPaths is empty when no NAS path
// is known yet.
type NASDeliveryFile struct {
	Path      string   `json:"path"`
	SHA256    string   `json:"sha256"`
	SizeBytes int64    `json:"size_bytes"`
	NASPaths  []string `json:"nas_paths"`
}

type nasDeliveryQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// NASDeliveryServeMap names, for each served file, every NAS path the copy
// pipeline or collation recorded for its exact R2 object. Sorted by delivery path.
func NASDeliveryServeMap(ctx context.Context, db nasDeliveryQuerier, connectionID int64, served []NASDeliveryServed) ([]NASDeliveryFile, error) {
	keys, shas, sizes := make([]string, len(served)), make([]string, len(served)), make([]int64, len(served))
	for i, f := range served {
		keys[i], shas[i], sizes[i] = f.Key, f.SHA256, f.SizeBytes
	}
	// A path counts only where the copy queue or collation recorded this exact
	// object: same key, sha256 and size.
	rows, err := db.Query(ctx, `WITH k(key, sha, size) AS (SELECT * FROM unnest($2::text[], $3::text[], $4::bigint[]))
SELECT key, p FROM (
 SELECT k.key, i.item->>'relative_path' AS p FROM nas_r2_copy_items i JOIN k ON k.key=i.item->>'object_key' AND k.sha=i.item->>'sha256' AND k.size::text=i.item->>'size_bytes' WHERE i.connection_id=$1
 UNION SELECT k.key, 'joined/'||o.nas_relative_path FROM recording_collation_outputs o JOIN k ON k.key=o.object_key AND k.sha=o.sha256 AND k.size=o.size_bytes
) c WHERE p IS NOT NULL ORDER BY key, p`, connectionID, keys, shas, sizes)
	if err != nil {
		return nil, err
	}
	paths := map[string][]string{}
	for rows.Next() {
		var key, p string
		if err := rows.Scan(&key, &p); err != nil {
			rows.Close()
			return nil, err
		}
		if NASListingPathValid(p) {
			paths[key] = append(paths[key], p)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]NASDeliveryFile, len(served))
	for i, f := range served {
		out[i] = NASDeliveryFile{Path: f.Path, SHA256: f.SHA256, SizeBytes: f.SizeBytes, NASPaths: append([]string{}, paths[f.Key]...)}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

func (s *Server) handleAccountConnectionDeliveryServe(w http.ResponseWriter, r *http.Request) {
	cid, ok := s.nasRestoreConnection(r.Context(), w, r)
	if !ok {
		return
	}
	resp := nasDeliveryServeResponse{Mode: config.NASDeliveryServeOff}
	if cid == nasDeliveryServeConnectionID {
		resp.Mode = s.cfg.NASDeliveryServeMode
	}
	if resp.Mode == config.NASDeliveryServeServe {
		resp.Relay = &nasDeliveryRelay{Addr: s.cfg.NASDeliveryRelayAddr, Token: s.cfg.NASDeliveryRelayToken}
	}
	w.Header().Set("Cache-Control", "private, no-store")
	util.WriteJSON(w, http.StatusOK, resp)
}

func (s *Server) handleAccountConnectionDeliveryServeMap(w http.ResponseWriter, r *http.Request) {
	cid, ok := s.nasRestoreConnection(r.Context(), w, r)
	if !ok {
		return
	}
	if cid != nasDeliveryServeConnectionID || s.cfg.NASDeliveryServeMode == config.NASDeliveryServeOff {
		util.WriteError(w, http.StatusNotFound, "delivery serving is off")
		return
	}
	reg, err := s.loadPublicDeliveryRegistry(r.Context(), "")
	if err != nil {
		util.WriteError(w, http.StatusServiceUnavailable, "delivery registry unavailable")
		return
	}
	served := make([]NASDeliveryServed, 0, len(reg.Files))
	for _, f := range reg.Files {
		served = append(served, NASDeliveryServed{Key: f.Key, Path: f.Path, SHA256: f.SHA256, SizeBytes: f.SizeBytes})
	}
	files, err := NASDeliveryServeMap(r.Context(), s.pool, cid, served)
	if err != nil {
		util.WriteError(w, http.StatusServiceUnavailable, "delivery map unavailable")
		return
	}
	body := struct {
		Generation string            `json:"generation"`
		Files      []NASDeliveryFile `json:"files"`
	}{reg.Generation, files}
	w.Header().Set("Content-Type", "application/json")
	if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		_ = json.NewEncoder(w).Encode(body)
		return
	}
	w.Header().Set("Content-Encoding", "gzip")
	zw := gzip.NewWriter(w)
	_ = json.NewEncoder(zw).Encode(body)
	_ = zw.Close()
}
