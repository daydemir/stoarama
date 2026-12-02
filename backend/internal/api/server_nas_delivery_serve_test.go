package api

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daydemir/stoarama/backend/internal/config"
)

func TestNASDeliveryServeSwitchIsConnection13AndRelayOnlyWhenServing(t *testing.T) {
	pool := cleanupTestPool(t)
	cases := []struct {
		mode    config.NASDeliveryServeMode
		key     int64
		want    config.NASDeliveryServeMode
		relayed bool
	}{
		{config.NASDeliveryServeOff, 5, config.NASDeliveryServeOff, false},
		{config.NASDeliveryServeCheck, 5, config.NASDeliveryServeCheck, false},
		{config.NASDeliveryServeServe, 5, config.NASDeliveryServeServe, true},
		{config.NASDeliveryServeServe, 6, config.NASDeliveryServeOff, false},
	}
	for _, c := range cases {
		s := &Server{pool: pool, cfg: config.Config{NASDeliveryServeMode: c.mode, NASDeliveryRelayAddr: "relay.example.org:7000", NASDeliveryRelayToken: "relay-token-0123456789"}}
		account := map[int64]int64{5: 47, 6: 48}[c.key]
		w := cleanupCall(t, s.handleAccountConnectionDeliveryServe, account, c.key, "", "", nil)
		var got nasDeliveryServeResponse
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil {
			t.Fatalf("%v: %d %s", c, w.Code, w.Body.String())
		}
		if got.Mode != c.want || (got.Relay != nil) != c.relayed {
			t.Fatalf("%v: got %+v", c, got)
		}
		if c.relayed && (got.Relay.Addr != "relay.example.org:7000" || got.Relay.Token != "relay-token-0123456789") {
			t.Fatalf("relay %+v", got.Relay)
		}
		if c.want == config.NASDeliveryServeOff {
			if w := cleanupCall(t, s.handleAccountConnectionDeliveryServeMap, account, c.key, "", "", nil); w.Code != 404 {
				t.Fatalf("%v: map served while off: %d", c, w.Code)
			}
		}
	}
}

func TestNASDeliveryServeMapNamesEveryRecordedNASPath(t *testing.T) {
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("delivery_serve_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	cfg, _ := pgxpool.ParseConfig(dsn)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	if _, err = pool.Exec(ctx, `CREATE TABLE nas_r2_copy_items(connection_id bigint, kind text, item jsonb);
CREATE TABLE recording_collation_outputs(object_key text, nas_relative_path text, sha256 text, size_bytes bigint);
INSERT INTO nas_r2_copy_items VALUES
 (13,'collated','{"object_key":"k1","sha256":"a","size_bytes":1,"relative_path":"joined/x/k1.mp4"}'),
 (13,'served','{"object_key":"k1","sha256":"a","size_bytes":1,"relative_path":"joined/a/k1.mp4"}'),
 (14,'served','{"object_key":"k1","sha256":"a","size_bytes":1,"relative_path":"joined/other.mp4"}'),
 (13,'served','{"object_key":"k1","sha256":"z","size_bytes":1,"relative_path":"joined/wrong-sha.mp4"}'),
 (13,'served','{"object_key":"k1","sha256":"a","size_bytes":9,"relative_path":"joined/wrong-size.mp4"}'),
 (13,'served','{"object_key":"k2","sha256":"b","size_bytes":2,"relative_path":"../escape.mp4"}'),
 (13,'served','{"object_key":"k2","sha256":"b","size_bytes":2,"relative_path":"joined/b1/y/k2.mp4"}');
INSERT INTO recording_collation_outputs VALUES('k1','x/k1.mp4','a',1),('k3',NULL,'c',3),('k3','z/k3.mp4','c',4);`); err != nil {
		t.Fatal(err)
	}
	served := []NASDeliveryServed{
		{Key: "k1", Path: "s/1.mp4", SHA256: "a", SizeBytes: 1},
		{Key: "k2", Path: "s/2.mp4", SHA256: "b", SizeBytes: 2},
		{Key: "k3", Path: "s/3.mp4", SHA256: "c", SizeBytes: 3},
		{Key: "k4", Path: "s/0.mp4", SHA256: "d", SizeBytes: 4},
	}
	got, err := NASDeliveryServeMap(ctx, pool, 13, served)
	if err != nil {
		t.Fatal(err)
	}
	want := []NASDeliveryFile{
		{Path: "s/0.mp4", SHA256: "d", SizeBytes: 4, NASPaths: []string{}},
		{Path: "s/1.mp4", SHA256: "a", SizeBytes: 1, NASPaths: []string{"joined/a/k1.mp4", "joined/x/k1.mp4"}},
		{Path: "s/2.mp4", SHA256: "b", SizeBytes: 2, NASPaths: []string{"joined/b1/y/k2.mp4"}},
		{Path: "s/3.mp4", SHA256: "c", SizeBytes: 3, NASPaths: []string{}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
}
