package api

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// slowReader yields n bytes in small pieces with a pause between them, like a
// large R2 body reaching a slow researcher's connection.
type slowReader struct {
	left  int
	pause time.Duration
}

func (s *slowReader) Read(p []byte) (int, error) {
	if s.left == 0 {
		return 0, io.EOF
	}
	time.Sleep(s.pause)
	n := min(len(p), min(s.left, 4096))
	for i := range p[:n] {
		p[i] = 'x'
	}
	s.left -= n
	return n, nil
}

// TestGlobalDeliveryStreamOutlivesServerWriteTimeout reproduces QA-9: a
// download that keeps making progress must finish even when it takes longer
// than the server-wide WriteTimeout (60 s in production, 300 ms here).
func TestGlobalDeliveryStreamOutlivesServerWriteTimeout(t *testing.T) {
	const size = 64 * 4096
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		WriteTimeout: 300 * time.Millisecond,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "262144")
			w.WriteHeader(http.StatusOK)
			// 64 pieces x 20 ms is ~1.3 s, well past the 300 ms server timeout.
			_, _ = copyWithWriteProgress(w, &slowReader{left: size, pause: 20 * time.Millisecond}, size, 300*time.Millisecond)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()
	resp, err := http.Get("http://" + ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("download cut off after %d of %d bytes: %v", len(got), size, err)
	}
	if len(got) != size || !bytes.Equal(got[:8], []byte("xxxxxxxx")) {
		t.Fatalf("got %d bytes, want %d", len(got), size)
	}
}

// TestGlobalDeliveryStreamStillTimesOutAStalledClient keeps slowloris
// protection: a body that stops making progress hits the idle deadline.
func TestGlobalDeliveryStreamStillTimesOutAStalledClient(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1073741824")
		w.WriteHeader(http.StatusOK)
		_, err := copyWithWriteProgress(w, &slowReader{left: 1 << 30, pause: 0}, 1<<30, 200*time.Millisecond)
		done <- err
	})}
	go srv.Serve(ln)
	defer srv.Close()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("GET / HTTP/1.1\r\nHost: x\r\n\r\n"))
	// Never read: the socket buffer fills, writes block, the idle deadline fires.
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a stalled client must end the copy with a write error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a stalled client held the stream open past its idle deadline")
	}
}

// TestStreamUntilEOFOutlivesServerWriteTimeout covers the unknown-length mode
// (release artifacts): a progressing body of unknown length also finishes.
func TestStreamUntilEOFOutlivesServerWriteTimeout(t *testing.T) {
	const size = 64 * 4096
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		WriteTimeout: 300 * time.Millisecond,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = copyWithWriteProgress(w, &slowReader{left: size, pause: 20 * time.Millisecond}, -1, 300*time.Millisecond)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()
	resp, err := http.Get("http://" + ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil || len(got) != size {
		t.Fatalf("got %d of %d bytes: %v", len(got), size, err)
	}
}
