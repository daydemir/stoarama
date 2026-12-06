package main

import (
	"strings"
	"testing"
)

// copyTextField decodes exactly the seven escapes COPY's text format writes, and refuses everything else: a key that
// holds a literal backslash arrives as two, and a reader that matched it undecoded would look up the real key and miss
// the hold over it.
func TestCopyTextFieldDecodesCopyEscapes(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", ""},
		{"managed/k/a.mp4", "managed/k/a.mp4"},
		{`managed/k/back\\slash.mp4`, `managed/k/back\slash.mp4`},
		{`\\`, `\`},
		{`\b\f\n\r\t\v`, "\b\f\n\r\t\v"},
		{`a\tb\\c`, "a\tb\\c"},
		{`\\\\`, `\\`},
	} {
		if got, err := copyTextField(c.in); err != nil || got != c.want {
			t.Fatalf("copyTextField(%q) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, in := range []string{
		`managed/k/bad\q.mp4`, // not an escape COPY writes
		`managed/k/trailing\`, // a backslash with nothing after it
		`\N`,                  // NULL: the export names no key
		`\`,                   // the same refusal, alone
		`a\\Nb`,               // a decoded backslash then a plain N: not a NULL, still fine
		`\x41`,                // COPY writes no hex escape in text format
	} {
		got, err := copyTextField(in)
		if in == `a\\Nb` {
			if err != nil || got != `a\Nb` {
				t.Fatalf("copyTextField(%q) = %q, %v; want a decoded backslash", in, got, err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("copyTextField(%q) = %q; want a refusal", in, got)
		}
	}
}

// eachCopyTSV decodes every field of a psql COPY export, so a hold's key compares byte for byte with the listing's.
func TestEachCopyTSVDecodesEveryField(t *testing.T) {
	src := sourceFile{path: "protect.tsv", data: []byte("nas_cleanup_hold\tmanaged/k/back\\\\slash.mp4\n" +
		"owner_keep_prefix\tjoined/nightly\\\\x/\n")}
	var rows [][]string
	if err := src.eachCopyTSV(2, func(c []string) error { rows = append(rows, append([]string(nil), c...)); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0][1] != `managed/k/back\slash.mp4` || rows[1][1] != `joined/nightly\x/` {
		t.Fatalf("decoded rows %q", rows)
	}
	// A malformed field refuses the whole read rather than skipping the row it could not decode.
	bad := sourceFile{path: "protect.tsv", data: []byte("nas_cleanup_hold\tmanaged/k/bad\\q.mp4\n")}
	if err := bad.eachCopyTSV(2, func([]string) error { return nil }); err == nil || !strings.Contains(err.Error(), "unknown escape") {
		t.Fatalf("an undecodable field was accepted: %v", err)
	}
}
