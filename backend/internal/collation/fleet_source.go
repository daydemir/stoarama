package collation

// Fleet source grants are delivered only over the controller's private SSH
// pipes. The worker has no storage credentials and cannot choose an R2 key.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

const (
	FleetGetTTL    = 120 * time.Second
	FleetMaxGetTTL = 180 * time.Second
	FleetLeaseTTL  = 30 * time.Minute
	FleetMaxNet    = 16
	fleetMaxFrame  = 4 << 20
	fleetMaxSource = 2_500_000_000
)

var (
	fleetHost = regexp.MustCompile(`^[0-9a-f]{32}\.r2\.cloudflarestorage\.com$`)
	fleetSHA  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type FleetLease struct {
	Work          HourWork  `json:"work"`
	Host          string    `json:"host"`
	Bucket        string    `json:"bucket"`
	ExpiresAt     time.Time `json:"expires_at"`
	Net           int       `json:"net"`
	MediaTool     string    `json:"media_tool,omitempty"`
	ReadBenchmark bool      `json:"read_benchmark,omitempty"`
}

// FleetLeaseClips must run on Jelly. Only a per-hour ordinal leaves it.
// Input order is the planner's canonical chronological/ID order.
func FleetLeaseClips(clips []Clip) ([]Clip, error) {
	out := make([]Clip, len(clips))
	groups := make(map[string]uint32)
	for i, c := range clips {
		if c.CaptureLeaseOrdinal != 0 {
			return nil, errors.New("fleet catalog lease representation refused")
		}
		if c.CaptureLeaseToken != "" {
			n, ok := groups[c.CaptureLeaseToken]
			if !ok {
				n = uint32(len(groups) + 1)
				groups[c.CaptureLeaseToken] = n
			}
			c.CaptureLeaseOrdinal = n
			c.CaptureLeaseToken = ""
		}
		out[i] = c
	}
	return out, nil
}

func (l FleetLease) Validate(now time.Time) error {
	w := l.Work
	want, err := HourIDFor(w.BatchID, w.RecordingID, w.LocalDate, w.DeliveryHour)
	if err != nil || want != w.HourID || !IsRecoveryBatch(w.BatchID) ||
		w.Restore != nil || w.SupersedesHourID != "" || w.SupersedesHourRecordID != 0 ||
		!fleetHost.MatchString(l.Host) || l.Bucket != "stoarama" ||
		!l.ExpiresAt.After(now) || l.ExpiresAt.After(now.Add(FleetLeaseTTL)) ||
		l.Net < 1 || l.Net > FleetMaxNet || len(w.Clips) == 0 || len(w.Clips) > 200 {
		return errors.New("fleet lease refused")
	}
	var total int64
	seen := map[int64]bool{}
	groups := map[uint32]bool{}
	for _, c := range w.Clips {
		// Capture lease tokens are never exported to a worker, including old
		// worklists. A future proof representation needs a separate review.
		if c.ClipID <= 0 || seen[c.ClipID] || c.RecordingID != w.RecordingID ||
			c.Bucket != l.Bucket || c.ObjectKey == "" || path.Clean(c.ObjectKey) != c.ObjectKey ||
			strings.HasPrefix(c.ObjectKey, "/") || !fleetSHA.MatchString(c.SHA256) ||
			c.SizeBytes <= 0 || c.SizeBytes > fleetMaxSource-total ||
			c.Purged || c.KnownBroken || c.CaptureLeaseToken != "" {
			return errors.New("fleet source identity refused")
		}
		if n := c.CaptureLeaseOrdinal; n != 0 && !groups[n] {
			if n != uint32(len(groups)+1) {
				return errors.New("fleet lease ordinal order refused")
			}
			groups[n] = true
		}
		seen[c.ClipID] = true
		total += c.SizeBytes
	}
	return nil
}

// Framing prevents an untrusted child from forcing unbounded allocation. Never
// return a decoder or pipe error that could contain a signed URL.
func WriteFleetFrame(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil || len(b) == 0 || len(b) > fleetMaxFrame {
		return errors.New("fleet frame encoding refused")
	}
	defer clear(b)
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(b)))
	if n, err := w.Write(header[:]); err != nil || n != len(header) {
		return errors.New("fleet frame write failed")
	}
	if n, err := w.Write(b); err != nil || n != len(b) {
		return errors.New("fleet frame write failed")
	}
	return nil
}

func ReadFleetFrame(r io.Reader, v any) error {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return errors.New("fleet frame read failed")
	}
	n := binary.BigEndian.Uint32(header[:])
	if n == 0 || n > fleetMaxFrame {
		return errors.New("fleet frame size refused")
	}
	b := make([]byte, n)
	defer clear(b)
	if _, err := io.ReadFull(r, b); err != nil {
		return errors.New("fleet frame read failed")
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return errors.New("fleet frame decoding refused")
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("fleet frame trailing content refused")
	}
	return nil
}

type FleetClass string

const (
	FleetIssued   FleetClass = "issued"
	FleetOK       FleetClass = "ok"
	FleetTimeout  FleetClass = "timeout"
	FleetReset    FleetClass = "conn_reset"
	FleetHTTP5xx  FleetClass = "http_5xx"
	FleetRedirect FleetClass = "redirect"
	Fleet403      FleetClass = "http_403"
	Fleet404      FleetClass = "http_404"
	FleetIdentity FleetClass = "identity_mismatch"
	FleetExpired  FleetClass = "expired"
	FleetOther    FleetClass = "other"
)

func (c FleetClass) valid() bool {
	switch c {
	case FleetOK, FleetTimeout, FleetReset, FleetHTTP5xx, FleetRedirect, Fleet403, Fleet404, FleetIdentity, FleetExpired, FleetOther:
		return true
	default:
		return false
	}
}

func (c FleetClass) transient() bool {
	return c == FleetTimeout || c == FleetReset || c == FleetHTTP5xx
}

type fleetMessageKind string

const (
	fleetRequest  fleetMessageKind = "get"
	fleetFinish   fleetMessageKind = "finish"
	fleetBuilt    fleetMessageKind = "built"
	fleetMeasured fleetMessageKind = "measured"
	fleetAbort    fleetMessageKind = "abort"
)

type fleetMessage struct {
	Kind        fleetMessageKind `json:"kind"`
	ClipID      int64            `json:"clip_id,omitempty"`
	Attempt     int              `json:"attempt,omitempty"`
	Class       FleetClass       `json:"class,omitempty"`
	ManifestSHA string           `json:"manifest_sha256,omitempty"`
	Bytes       int64            `json:"bytes,omitempty"`
	StartedNS   int64            `json:"started_ns,omitempty"`
	ElapsedNS   int64            `json:"elapsed_ns,omitempty"`
}

type fleetReply struct {
	OK    bool                 `json:"ok"`
	Grant *r2.PresignedRequest `json:"grant,omitempty"`
}

type FleetReadMeasurement struct {
	Bytes     int64 `json:"bytes"`
	ElapsedNS int64 `json:"elapsed_ns"`
	Net       int   `json:"net"`
	Clips     int   `json:"clips"`
}

type FleetBuildResult struct {
	ManifestSHA     string                `json:"manifest_sha256"`
	VerifiedClipIDs []int64               `json:"verified_clip_ids"`
	ReadMeasurement *FleetReadMeasurement `json:"read_measurement,omitempty"`
}

type FleetAuditEvent struct {
	ClipID    int64      `json:"clip_id"`
	Attempt   int        `json:"attempt"`
	Class     FleetClass `json:"class"`
	ExpiresAt time.Time  `json:"expires_at,omitzero"`
	Bytes     int64      `json:"bytes,omitempty"`
	StartedNS int64      `json:"started_ns,omitempty"`
	ElapsedNS int64      `json:"elapsed_ns,omitempty"`
}

type FleetMint func(context.Context, Clip, time.Duration) (r2.PresignedRequest, error)
type FleetGuard func(context.Context) error

type fleetAttempt struct {
	count       int
	outstanding bool
	last        FleetClass
}

// ServeFleetSources is called by the Jelly controller with one reviewed lease,
// not an arbitrary path/key request from the worker. Its io.Reader/Writer are
// the private child pipes, never the operator's stdout/log.
func ServeFleetSources(ctx context.Context, rd io.Reader, wr io.Writer, lease FleetLease, mint FleetMint, guard FleetGuard, now func() time.Time, audit func(FleetAuditEvent)) (FleetBuildResult, error) {
	if err := lease.Validate(now()); err != nil {
		return FleetBuildResult{}, err
	}
	clips := make(map[int64]Clip, len(lease.Work.Clips))
	for _, c := range lease.Work.Clips {
		clips[c.ClipID] = c
	}
	states := map[int64]fleetAttempt{}
	outstanding := 0
	if err := WriteFleetFrame(wr, lease); err != nil {
		return FleetBuildResult{}, err
	}
	for {
		var m fleetMessage
		if err := ReadFleetFrame(rd, &m); err != nil {
			return FleetBuildResult{}, err
		}
		if ctx.Err() != nil || !lease.ExpiresAt.After(now()) {
			return FleetBuildResult{}, errors.New("fleet lease expired or stopped")
		}
		switch m.Kind {
		case fleetRequest:
			c, ok := clips[m.ClipID]
			s := states[m.ClipID]
			if !ok || m.Attempt != s.count+1 || m.Attempt > 2 ||
				s.outstanding || outstanding >= lease.Net || m.Class != "" || m.ManifestSHA != "" ||
				m.Bytes != 0 || m.StartedNS != 0 || m.ElapsedNS != 0 ||
				(s.count > 0 && !s.last.transient()) {
				return FleetBuildResult{}, errors.New("fleet grant request refused")
			}
			if err := guard(ctx); err != nil {
				return FleetBuildResult{}, errors.New("fleet grant sealed")
			}
			ttl := FleetGetTTL
			if left := lease.ExpiresAt.Sub(now()).Truncate(time.Second); left < ttl {
				ttl = left
			}
			if ttl <= 0 || ttl > FleetMaxGetTTL {
				return FleetBuildResult{}, errors.New("fleet grant TTL refused")
			}
			grant, err := mint(ctx, c, ttl)
			if err != nil {
				return FleetBuildResult{}, errors.New("fleet exact source grant failed")
			}
			expires, err := validateFleetGrant(grant, lease.Host, c, now(), lease.ExpiresAt)
			if err != nil {
				return FleetBuildResult{}, err
			}
			if ctx.Err() != nil || guard(ctx) != nil {
				return FleetBuildResult{}, errors.New("fleet grant sealed")
			}
			s.count++
			s.outstanding = true
			states[m.ClipID] = s
			outstanding++
			audit(FleetAuditEvent{ClipID: m.ClipID, Attempt: m.Attempt, Class: FleetIssued, ExpiresAt: expires})
			err = WriteFleetFrame(wr, fleetReply{OK: true, Grant: &grant})
			grant = r2.PresignedRequest{} // no grant retained in lease or state
			if err != nil {
				return FleetBuildResult{}, err
			}
		case fleetFinish:
			s := states[m.ClipID]
			if !s.outstanding || m.Attempt != s.count || m.ManifestSHA != "" || !m.Class.valid() {
				return FleetBuildResult{}, errors.New("fleet result refused")
			}
			if lease.ReadBenchmark {
				c := clips[m.ClipID]
				if m.StartedNS <= 0 || m.ElapsedNS <= 0 || m.ElapsedNS > int64(FleetLeaseTTL) ||
					(m.Class == FleetOK && m.Bytes != c.SizeBytes) || (m.Class != FleetOK && m.Bytes != 0) {
					return FleetBuildResult{}, errors.New("fleet benchmark attempt refused")
				}
			} else if m.Bytes != 0 || m.StartedNS != 0 || m.ElapsedNS != 0 {
				return FleetBuildResult{}, errors.New("fleet build attempt timing refused")
			}
			s.outstanding, s.last = false, m.Class
			states[m.ClipID] = s
			outstanding--
			audit(FleetAuditEvent{ClipID: m.ClipID, Attempt: m.Attempt, Class: m.Class, Bytes: m.Bytes, StartedNS: m.StartedNS, ElapsedNS: m.ElapsedNS})
			if m.Class != FleetOK && (!m.Class.transient() || s.count >= 2) {
				return FleetBuildResult{}, fmt.Errorf("fleet source failed clip=%d attempt=%d", m.ClipID, s.count)
			}
			if err := WriteFleetFrame(wr, fleetReply{OK: true}); err != nil {
				return FleetBuildResult{}, err
			}
		case fleetBuilt:
			if lease.ReadBenchmark || outstanding != 0 || !fleetSHA.MatchString(m.ManifestSHA) ||
				m.ClipID != 0 || m.Attempt != 0 || m.Class != "" ||
				m.Bytes != 0 || m.StartedNS != 0 || m.ElapsedNS != 0 {
				return FleetBuildResult{}, errors.New("fleet build result refused")
			}
			for _, s := range states {
				if s.last != FleetOK {
					return FleetBuildResult{}, errors.New("fleet incomplete source attempt")
				}
			}
			if err := WriteFleetFrame(wr, fleetReply{OK: true}); err != nil {
				return FleetBuildResult{}, err
			}
			result := FleetBuildResult{ManifestSHA: m.ManifestSHA}
			for id := range states {
				result.VerifiedClipIDs = append(result.VerifiedClipIDs, id)
			}
			sort.Slice(result.VerifiedClipIDs, func(i, j int) bool { return result.VerifiedClipIDs[i] < result.VerifiedClipIDs[j] })
			return result, nil
		case fleetMeasured:
			if !lease.ReadBenchmark || outstanding != 0 || m.ManifestSHA != "" || m.ClipID != 0 ||
				m.Attempt != 0 || m.Class != "" || m.StartedNS != 0 || m.ElapsedNS <= 0 ||
				m.ElapsedNS > int64(FleetLeaseTTL) || len(states) != len(clips) {
				return FleetBuildResult{}, errors.New("fleet read benchmark result refused")
			}
			var bytes int64
			result := FleetBuildResult{}
			for id, c := range clips {
				if states[id].last != FleetOK {
					return FleetBuildResult{}, errors.New("fleet benchmark incomplete")
				}
				bytes += c.SizeBytes
				result.VerifiedClipIDs = append(result.VerifiedClipIDs, id)
			}
			if bytes != m.Bytes {
				return FleetBuildResult{}, errors.New("fleet benchmark byte count refused")
			}
			sort.Slice(result.VerifiedClipIDs, func(i, j int) bool { return result.VerifiedClipIDs[i] < result.VerifiedClipIDs[j] })
			result.ReadMeasurement = &FleetReadMeasurement{Bytes: bytes, ElapsedNS: m.ElapsedNS, Net: lease.Net, Clips: len(clips)}
			if err := WriteFleetFrame(wr, fleetReply{OK: true}); err != nil {
				return FleetBuildResult{}, err
			}
			return result, nil
		case fleetAbort:
			return FleetBuildResult{}, errors.New("fleet worker stopped")
		default:
			return FleetBuildResult{}, errors.New("fleet message refused")
		}
	}
}

func validateFleetGrant(g r2.PresignedRequest, host string, c Clip, now, leaseEnd time.Time) (time.Time, error) {
	bad := errors.New("fleet exact GET grant refused")
	u, err := url.Parse(g.URL)
	if err != nil || g.Method != http.MethodGet || u.Scheme != "https" || u.Host != host ||
		u.User != nil || u.Fragment != "" || u.Path != "/"+c.Bucket+"/"+c.ObjectKey {
		return time.Time{}, bad
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return time.Time{}, bad
	}
	for k, v := range q {
		if len(v) != 1 || strings.EqualFold(k, "X-Amz-Security-Token") {
			return time.Time{}, bad
		}
	}
	date, err := time.Parse("20060102T150405Z", q.Get("X-Amz-Date"))
	if err != nil || date.After(now.Add(5*time.Second)) {
		return time.Time{}, bad
	}
	seconds, err := strconv.Atoi(q.Get("X-Amz-Expires"))
	if err != nil || seconds <= 0 || seconds > int(FleetMaxGetTTL/time.Second) ||
		q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" || !fleetSHA.MatchString(q.Get("X-Amz-Signature")) ||
		q.Get("X-Amz-Credential") == "" || q.Get("X-Amz-SignedHeaders") != "host;if-match" {
		return time.Time{}, bad
	}
	end := date.Add(time.Duration(seconds) * time.Second)
	if !end.After(now) || end.After(leaseEnd) {
		return time.Time{}, bad
	}
	tag := g.Headers.Get("If-Match")
	if len(tag) < 3 || tag[0] != '"' || tag[len(tag)-1] != '"' ||
		strings.ContainsAny(tag, "\r\n,") || (c.ETag != "" && strings.Trim(c.ETag, "\"") != strings.Trim(tag, "\"")) {
		return time.Time{}, bad
	}
	for k, v := range g.Headers {
		if len(v) != 1 || !(strings.EqualFold(k, "If-Match") ||
			(strings.EqualFold(k, "Host") && v[0] == host)) {
			return time.Time{}, bad
		}
	}
	return end, nil
}

func fleetTransport() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DisableCompression = true
	t.DisableKeepAlives = true
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	return &http.Client{Transport: t, CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}}
}

func fleetError(err error) FleetClass {
	var n net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &n) && n.Timeout():
		return FleetTimeout
	case errors.Is(err, syscall.ECONNRESET):
		return FleetReset
	default:
		return FleetOther
	}
}

// FleetSourceStore shares the local publisher, but never embeds a live R2
// client. Every download gets a fresh exact GET capability over the pipe.
type FleetSourceStore struct {
	LocalPublishStore
	lease  FleetLease
	rd     io.Reader
	wr     io.Writer
	mu     sync.Mutex
	client *http.Client
	now    func() time.Time
}

func NewFleetSourceStore(lease FleetLease, rd io.Reader, wr io.Writer, dir string) *FleetSourceStore {
	return &FleetSourceStore{
		LocalPublishStore: LocalPublishStore{Dir: dir},
		lease:             lease, rd: rd, wr: wr, client: fleetTransport(), now: time.Now,
	}
}

func (s *FleetSourceStore) exchange(m fleetMessage) (fleetReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := WriteFleetFrame(s.wr, m); err != nil {
		return fleetReply{}, err
	}
	var r fleetReply
	if err := ReadFleetFrame(s.rd, &r); err != nil || !r.OK {
		return fleetReply{}, errors.New("fleet controller response refused")
	}
	return r, nil
}

func (s *FleetSourceStore) Built(sha string) error {
	r, err := s.exchange(fleetMessage{Kind: fleetBuilt, ManifestSHA: sha})
	if err != nil || r.Grant != nil {
		return errors.New("fleet build acknowledgement refused")
	}
	return nil
}

func (s *FleetSourceStore) Measured(bytes int64, elapsed time.Duration) error {
	if !s.lease.ReadBenchmark {
		return errors.New("fleet benchmark mode required")
	}
	r, err := s.exchange(fleetMessage{Kind: fleetMeasured, Bytes: bytes, ElapsedNS: int64(elapsed)})
	if err != nil || r.Grant != nil {
		return errors.New("fleet read benchmark acknowledgement refused")
	}
	return nil
}

func (s *FleetSourceStore) Download(ctx context.Context, c Clip, dst string) (int64, string, error) {
	if s.lease.ReadBenchmark != (dst == "") {
		return 0, "", errors.New("fleet source destination mode refused")
	}
	for attempt := 1; attempt <= 2; attempt++ {
		if ctx.Err() != nil {
			return 0, "", errors.New("fleet source cancelled")
		}
		r, err := s.exchange(fleetMessage{Kind: fleetRequest, ClipID: c.ClipID, Attempt: attempt})
		if err != nil || r.Grant == nil {
			return 0, "", errors.New("fleet exact GET unavailable")
		}
		started := s.now()
		class := s.fetch(ctx, c, dst, *r.Grant)
		elapsed := s.now().Sub(started)
		r.Grant = nil
		result := fleetMessage{Kind: fleetFinish, ClipID: c.ClipID, Attempt: attempt, Class: class}
		if s.lease.ReadBenchmark {
			result.StartedNS = started.UnixNano()
			result.ElapsedNS = int64(elapsed)
			if class == FleetOK {
				result.Bytes = c.SizeBytes
			}
		}
		ack, err := s.exchange(result)
		if err != nil || ack.Grant != nil {
			return 0, "", fmt.Errorf("fleet source attempt %d class=%s not acknowledged", attempt, class)
		}
		if class == FleetOK {
			return c.SizeBytes, c.SHA256, nil
		}
		if !class.transient() || attempt == 2 {
			return 0, "", fmt.Errorf("fleet source verification %s", class)
		}
	}
	return 0, "", errors.New("fleet source attempts exhausted")
}

func (s *FleetSourceStore) fetch(ctx context.Context, c Clip, dst string, grant r2.PresignedRequest) FleetClass {
	end, err := validateFleetGrant(grant, s.lease.Host, c, s.now(), s.lease.ExpiresAt)
	if err != nil {
		return FleetIdentity
	}
	deadline := s.now().Add(90 * time.Second)
	if end.Before(deadline) {
		deadline = end
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, grant.URL, nil)
	if err != nil {
		return FleetIdentity
	}
	req.Header = grant.Headers.Clone()
	tag := req.Header.Get("If-Match")
	version := req.URL.Query().Get("versionId")
	grant = r2.PresignedRequest{}
	resp, err := s.client.Do(req)
	if err != nil {
		if !end.After(s.now()) {
			return FleetExpired
		}
		return fleetError(err) // never return the *url.Error containing the URL
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode >= 500 && resp.StatusCode <= 599:
		return FleetHTTP5xx
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return FleetRedirect
	case resp.StatusCode == http.StatusForbidden:
		return Fleet403
	case resp.StatusCode == http.StatusNotFound:
		return Fleet404
	case resp.StatusCode != http.StatusOK:
		return FleetOther
	case (resp.ContentLength >= 0 && resp.ContentLength != c.SizeBytes) ||
		resp.Header.Get("ETag") != tag ||
		(version != "" && resp.Header.Get("x-amz-version-id") != version):
		return FleetIdentity
	}
	// Benchmark reads the same exact bytes through the same checks, but
	// never creates a media file.
	var out io.Writer = io.Discard
	var f *os.File
	ok := false
	if !s.lease.ReadBenchmark {
		f, err = os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return FleetOther
		}
		out = f
		defer func() {
			if !ok {
				_ = os.Remove(dst)
			}
		}()
	}
	h := sha256.New()
	n, readErr := io.Copy(io.MultiWriter(out, h), io.LimitReader(resp.Body, c.SizeBytes+1))
	var closeErr error
	if f != nil {
		closeErr = f.Close()
	}
	if readErr != nil {
		if !end.After(s.now()) {
			return FleetExpired
		}
		return fleetError(readErr)
	}
	if closeErr != nil {
		return FleetOther
	}
	if n != c.SizeBytes || hex.EncodeToString(h.Sum(nil)) != c.SHA256 {
		return FleetIdentity
	}
	ok = true
	return FleetOK
}
