package api

import (
	"errors"
	"io"
	"net/http"
	"time"
)

// globalDeliveryStreamIdle is how long one chunk of a download may take to
// reach the client. The server-wide WriteTimeout (60 s) is a deadline for the
// whole response, which cut every large download off at about one minute
// (QA-9). A download that keeps making progress now never hits a deadline,
// while a stalled client still does.
const globalDeliveryStreamIdle = 60 * time.Second

const globalDeliveryStreamChunk = 1 << 20

// copyGlobalDeliveryBody streams exactly n bytes from body to w. Right before
// each write it moves the connection's write deadline to now+idle, so the
// deadline bounds how long one write may wait on the client, never the whole
// transfer or the time spent reading from storage. A ResponseWriter that
// cannot set deadlines (a test recorder) is copied as before.
func copyGlobalDeliveryBody(w http.ResponseWriter, body io.Reader, n int64, idle time.Duration) (int64, error) {
	rc := http.NewResponseController(w)
	buf := make([]byte, globalDeliveryStreamChunk)
	var written int64
	for written < n {
		chunk := int64(len(buf))
		if left := n - written; left < chunk {
			chunk = left
		}
		m, err := body.Read(buf[:chunk])
		if m > 0 {
			if derr := rc.SetWriteDeadline(time.Now().Add(idle)); derr != nil && !errors.Is(derr, http.ErrNotSupported) {
				return written, derr
			}
			k, werr := w.Write(buf[:m])
			written += int64(k)
			if werr != nil {
				return written, werr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && written < n {
				return written, io.ErrUnexpectedEOF
			}
			if errors.Is(err, io.EOF) {
				return written, nil
			}
			return written, err
		}
	}
	return written, nil
}
