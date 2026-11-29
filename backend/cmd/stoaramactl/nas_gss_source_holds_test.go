package main

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// The GSS roster loader (nas_cleanup_gss_source_holds, 0261) is append-only and
// must never guess which file a generation meant.
func TestNASGSSRosterParsesExactIdentities(t *testing.T) {
	rows, err := parseNASGSSRoster(strings.NewReader(`
{"generation":"g1","relative_path":"recordings/3/continuous/1789227000.mp4"}
{"generation":"g2","clip_id":42}
`))
	if err != nil || len(rows) != 2 || rows[0].RelativePath == "" || rows[1].ClipID != 42 || rows[1].Generation != "g2" {
		t.Fatalf("roster: %+v %v", rows, err)
	}
	for name, body := range map[string]string{
		"empty":             "",
		"no generation":     `{"clip_id":1}`,
		"both identities":   `{"generation":"g","clip_id":1,"relative_path":"a/b.mp4"}`,
		"neither identity":  `{"generation":"g"}`,
		"unknown field":     `{"generation":"g","clip_id":1,"extra":true}`,
		"negative clip":     `{"generation":"g","clip_id":-1}`,
		"repeated identity": `{"generation":"g","clip_id":1}` + "\n" + `{"generation":"g2","clip_id":1}`,
		"not one object":    `{"generation":"g","clip_id":1} {}`,
		"repeated path":     `{"generation":"g","relative_path":"a/b.mp4"}` + "\n" + `{"generation":"g2","relative_path":"a/b.mp4"}`,
	} {
		if _, err := parseNASGSSRoster(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestNASGSSRosterResolvesOnlyCanonicalPaths(t *testing.T) {
	for path, ok := range map[string]bool{
		"recordings/3/continuous/1789227000.mp4": true,
		"joined/g/objects/x.mp4":                 true,
		"/recordings/3/x.mp4":                    false,
		"recordings//3/x.mp4":                    false,
		"recordings/3/../x.mp4":                  false,
		"recordings\\3\\x.mp4":                   false,
		"":                                       false,
		" .":                                     false,
	} {
		if validNASRelativePath(path) != ok {
			t.Errorf("%q: want %v", path, ok)
		}
	}
}

// A roster whose identity names no account clip stops the import; it never
// writes a partial hold set from a guessed mapping.
func TestNASGSSRosterClipIDsRequireOneAccountClip(t *testing.T) {
	rows := []nasGSSHoldRow{{Generation: "g", RelativePath: "recordings/3/continuous/1789227000.mp4"}}
	if _, err := nasGSSHoldClipIDs(context.Background(), noRowQuerier{}, rows); err == nil {
		t.Fatal("an unresolvable path was accepted")
	}
	if _, err := nasGSSHoldClipIDs(context.Background(), noRowQuerier{}, []nasGSSHoldRow{{Generation: "g", ClipID: 7}}); err == nil {
		t.Fatal("an unresolvable clip id was accepted")
	}
}

type noRowQuerier struct{}

func (noRowQuerier) QueryRow(context.Context, string, ...any) pgx.Row { return noRow{} }

type noRow struct{}

func (noRow) Scan(...any) error { return pgx.ErrNoRows }
