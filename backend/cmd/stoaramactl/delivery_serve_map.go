package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/config"
)

// deliveryServeSummary is the read-only progress report for serving a GSS
// generation from the NAS: served files with and without a known NAS path.
type deliveryServeSummary struct {
	Generation    string `json:"generation"`
	ServedFiles   int    `json:"served_files"`
	ServedBytes   int64  `json:"served_bytes"`
	MappedFiles   int    `json:"mapped_files"`
	MappedBytes   int64  `json:"mapped_bytes"`
	UnmappedFiles int    `json:"unmapped_files"`
	UnmappedBytes int64  `json:"unmapped_bytes"`
}

func loadDeliveryServeRegistry(path string) (string, []api.NASDeliveryServed, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", nil, err
	}
	defer f.Close()
	var reader io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		z, err := gzip.NewReader(f)
		if err != nil {
			return "", nil, err
		}
		defer z.Close()
		reader = z
	}
	var reg struct {
		Generation string `json:"generation"`
		Files      map[string]struct {
			Key       string `json:"key"`
			Path      string `json:"path"`
			SHA256    string `json:"sha256"`
			SizeBytes int64  `json:"size_bytes"`
		} `json:"files"`
	}
	if err := json.NewDecoder(reader).Decode(&reg); err != nil {
		return "", nil, err
	}
	if len(reg.Generation) != 32 || len(reg.Files) == 0 {
		return "", nil, errors.New("registry has no generation or no files")
	}
	served := make([]api.NASDeliveryServed, 0, len(reg.Files))
	for _, f := range reg.Files {
		if f.Key == "" || f.Path == "" || len(f.SHA256) != 64 || f.SizeBytes <= 0 {
			return "", nil, fmt.Errorf("registry file %q is incomplete", f.Path)
		}
		served = append(served, api.NASDeliveryServed{Key: f.Key, Path: f.Path, SHA256: f.SHA256, SizeBytes: f.SizeBytes})
	}
	return reg.Generation, served, nil
}

func summarizeDeliveryServe(generation string, files []api.NASDeliveryFile) deliveryServeSummary {
	sum := deliveryServeSummary{Generation: generation}
	for _, f := range files {
		sum.ServedFiles++
		sum.ServedBytes += f.SizeBytes
		if len(f.NASPaths) == 0 {
			sum.UnmappedFiles++
			sum.UnmappedBytes += f.SizeBytes
		} else {
			sum.MappedFiles++
			sum.MappedBytes += f.SizeBytes
		}
	}
	return sum
}

func writeDeliveryServeUnmapped(path string, files []api.NASDeliveryFile) error {
	out, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "path\tsize_bytes\tsha256")
	for _, f := range files {
		if len(f.NASPaths) == 0 {
			fmt.Fprintf(out, "%s\t%d\t%s\n", f.Path, f.SizeBytes, f.SHA256)
		}
	}
	return out.Close()
}

// runDeliveryServeMap reports, read-only, how much of a published generation
// the NAS name map can already serve (docs/NAS_DELIVERY_SERVE.md).
func runDeliveryServeMap(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("delivery-serve-map", flag.ExitOnError)
	registry := fs.String("registry", "", "published generation registry.json or registry.json.gz")
	unmapped := fs.String("unmapped", "", "write served files with no known NAS path to this new TSV")
	_ = fs.Parse(args)
	if *registry == "" || fs.NArg() != 0 {
		log.Fatal("usage: stoaramactl delivery-serve-map --registry FILE [--unmapped FILE.tsv]")
	}
	generation, served, err := loadDeliveryServeRegistry(*registry)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := r2RetireOpenPool(ctx, cfg, true)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	files, err := api.NASDeliveryServeMap(ctx, pool, 13, served)
	if err != nil {
		log.Fatal(err)
	}
	if *unmapped != "" {
		if err := writeDeliveryServeUnmapped(*unmapped, files); err != nil {
			log.Fatal(err)
		}
	}
	out, _ := json.MarshalIndent(summarizeDeliveryServe(generation, files), "", "  ")
	fmt.Println(string(out))
}
