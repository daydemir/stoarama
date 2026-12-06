package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
)

// sourceFile is one input file read exactly once. Its digest and every parse
// come from the same bytes in memory, so a file cannot be hashed as one thing
// and parsed as another. Re-reading a path is deliberately not this type: the
// per-batch proof re-reads pins and listings to see them as they are now.
type sourceFile struct {
	path string
	data []byte
	sha  string
}

// inputSet reads each path's bytes at most once per run and hands out the same
// sourceFile for every later request, so a run's rules, admission and pins are
// all judged from one consistent snapshot of each file.
type inputSet struct {
	mu    sync.Mutex
	files map[string]sourceFile
}

func newInputSet() *inputSet { return &inputSet{files: map[string]sourceFile{}} }

// file reads path once and caches the bytes and their SHA-256.
func (s *inputSet) file(path string) (sourceFile, error) {
	if path == "" {
		return sourceFile{}, fmt.Errorf("no file given")
	}
	s.mu.Lock()
	f, ok := s.files[path]
	s.mu.Unlock()
	if ok {
		return f, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return sourceFile{}, err
	}
	sum := sha256.Sum256(data)
	f = sourceFile{path: path, data: data, sha: hex.EncodeToString(sum[:])}
	s.mu.Lock()
	s.files[path] = f
	s.mu.Unlock()
	return f, nil
}

// optional reads path when it was given and returns the zero file otherwise.
func (s *inputSet) optional(path string) (sourceFile, error) {
	if path == "" {
		return sourceFile{}, nil
	}
	return s.file(path)
}

// sha256 is the digest of path as this run read it, never a second read.
func (s *inputSet) sha256(path string) (string, error) {
	f, err := s.file(path)
	if err != nil {
		return "", err
	}
	return f.sha, nil
}

// eachLine runs fn on every non-empty line of the bytes already in memory.
func (f sourceFile) eachLine(fn func(string) error) error {
	return eachLineData(f.path, f.data, fn)
}

// eachTSV splits every non-empty line into exactly cols tab-separated fields.
func (f sourceFile) eachTSV(cols int, fn func([]string) error) error {
	return f.eachLine(func(line string) error {
		c := strings.Split(line, "\t")
		if len(c) != cols {
			return fmt.Errorf("want %d columns, got %d", cols, len(c))
		}
		return fn(c)
	})
}

// eachCopyTSV is eachTSV over a psql `COPY ... TO STDOUT` text-format export (sql/*.sql run by psql -XqAt): it splits
// on tab, then decodes every field. psql escapes the bytes, so a key holding one literal backslash arrives as two and
// a reader that matched it undecoded would look up the real key and miss its hold.
func (f sourceFile) eachCopyTSV(cols int, fn func([]string) error) error {
	return f.eachTSV(cols, func(c []string) error {
		for i, v := range c {
			d, err := copyTextField(v)
			if err != nil {
				return err
			}
			c[i] = d
		}
		return fn(c)
	})
}

// copyTextField decodes one field of a COPY text-format export: the seven escapes COPY writes, and nothing else. A
// trailing backslash, an unknown escape or a NULL (\N) is an error: this reader has no value to guess for it.
func copyTextField(s string) (string, error) {
	if !strings.Contains(s, `\`) {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		if i++; i == len(s) {
			return "", errors.New("COPY text field ends in a bare backslash")
		}
		switch c := s[i]; c {
		case '\\':
			b.WriteByte('\\')
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'v':
			b.WriteByte('\v')
		case 'N':
			return "", errors.New("COPY text field is NULL (\\N): the export names no key")
		default:
			return "", fmt.Errorf("COPY text field has the unknown escape %q", s[i-1:i+1])
		}
	}
	return b.String(), nil
}

// eachTSVData splits the bytes of one in-memory file into exactly cols fields.
func eachTSVData(path string, data []byte, cols int, fn func([]string) error) error {
	return eachLineData(path, data, func(line string) error {
		c := strings.Split(line, "\t")
		if len(c) != cols {
			return fmt.Errorf("want %d columns, got %d", cols, len(c))
		}
		return fn(c)
	})
}

func eachLineData(path string, data []byte, fn func(string) error) error {
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	n := 0
	for sc.Scan() {
		n++
		if sc.Text() == "" {
			continue
		}
		if err := fn(sc.Text()); err != nil {
			return fmt.Errorf("%s:%d: %w", path, n, err)
		}
	}
	return sc.Err()
}

// digestOf pins an in-memory list of strings (the allowed prefixes, the
// required keep sources) with the same weight as a file digest. Each value is
// length-prefixed before hashing: a newline join would make ["a\nb"] and
// ["a","b"] the same pin, and two different lists must never share one.
func digestOf(values []string) string {
	h := sha256.New()
	var n [8]byte
	for _, v := range values {
		binary.BigEndian.PutUint64(n[:], uint64(len(v)))
		h.Write(n[:])
		h.Write([]byte(v))
	}
	return hex.EncodeToString(h.Sum(nil))
}
