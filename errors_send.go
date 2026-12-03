package viakite

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// maxErrorBatchBytes keeps a request under the errors endpoint's 1 MB.
const maxErrorBatchBytes = 900 << 10

// defaultSpikePause is how long sending stops after a 429 that didn't say.
const defaultSpikePause = time.Minute

// errorEvent is one event as POST /v1/errors takes it.
type errorEvent struct {
	EventID     string            `json:"event_id"`
	Timestamp   string            `json:"timestamp"`
	Platform    string            `json:"platform"`
	Level       string            `json:"level"`
	Exception   []exception       `json:"exception,omitempty"`
	Message     string            `json:"message,omitempty"`
	Fingerprint []string          `json:"fingerprint,omitempty"`
	Release     string            `json:"release,omitempty"`
	Environment string            `json:"environment,omitempty"`
	ServerName  string            `json:"server_name,omitempty"`
	User        *errorUser        `json:"user,omitempty"`
	Request     *errorRequest     `json:"request,omitempty"`
	Tags        map[string]string `json:"tags,omitempty"`
	Extra       map[string]any    `json:"extra,omitempty"`
	Contexts    map[string]any    `json:"contexts,omitempty"`
	TraceID     string            `json:"trace_id,omitempty"`
	SpanID      string            `json:"span_id,omitempty"`
	SDK         errorSDK          `json:"sdk"`

	req *http.Request // the request WithRequest named, for release health
}

type errorUser struct {
	ID string `json:"id"`
}

type errorRequest struct {
	URL     string            `json:"url,omitempty"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

type errorSDK struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// errorQueue holds the error events waiting to be sent, apart from the
// Analytics events, and the end of a spike pause.
type errorQueue struct {
	mu          sync.Mutex
	events      []*errorEvent
	pausedUntil time.Time
}

// paused says whether a 429 asked to stop sending until a later time.
// The caller holds q.mu.
func (q *errorQueue) paused(now time.Time) bool { return now.Before(q.pausedUntil) }

// addError queues e and returns its id, or "" when it was dropped.
func (c *Client) addError(e *errorEvent) string {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return ""
	}
	if c.opts.PublicKey == "" {
		// POST /v1/errors takes public keys only.
		c.debugf("error not sent: errors need Options.PublicKey (pk_…)")
		return ""
	}
	q := &c.errs
	q.mu.Lock()
	if q.paused(time.Now()) || len(q.events) >= c.opts.MaxQueueSize {
		q.mu.Unlock()
		return ""
	}
	q.events = append(q.events, e)
	full := len(q.events) >= c.opts.FlushAt
	q.mu.Unlock()
	if full {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
	return e.EventID
}

// nextErrors takes the next batch: up to 100 events and about 900 KB.
// While a spike pause lasts, everything waiting is dropped instead.
func (c *Client) nextErrors() []json.RawMessage {
	q := &c.errs
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.paused(time.Now()) {
		q.events = nil
		return nil
	}
	var batch []json.RawMessage
	size, n := 16, 0
	for n < len(q.events) && len(batch) < MaxBatch {
		b, err := json.Marshal(q.events[n])
		n++
		if err != nil {
			continue // a value in Extra that JSON can't hold
		}
		if size += len(b) + 1; len(batch) > 0 && size > maxErrorBatchBytes {
			n--
			break
		}
		batch = append(batch, b)
	}
	q.events = q.events[n:]
	return batch
}

// flushErrors sends every error event waiting now. The caller holds
// c.sending.
func (c *Client) flushErrors(ctx context.Context) error {
	var errs []error
	for {
		batch := c.nextErrors()
		if len(batch) == 0 {
			return errors.Join(errs...)
		}
		if err := c.sendErrors(ctx, batch); err != nil {
			errs = append(errs, err)
		}
	}
}

// sendErrors posts one batch, trying again after network errors, timeouts
// and 5xx as send does. A 429 is spike protection: the batch is dropped,
// never retried, and sending pauses until Retry-After.
func (c *Client) sendErrors(ctx context.Context, batch []json.RawMessage) error {
	body, err := json.Marshal(map[string][]json.RawMessage{"events": batch})
	if err != nil {
		return &Error{Status: 400, Code: "bad_request", Message: err.Error(), Events: len(batch)}
	}
	var last *Error
	for attempt := 0; attempt <= c.opts.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := c.sleep(ctx, backoff(attempt, 0)); err != nil {
				return &Error{Message: err.Error(), Events: len(batch)}
			}
		}
		last = c.postErrors(ctx, c.opts.ErrorsEndpoint, body, len(batch))
		switch {
		case last == nil:
			return nil
		case last.Status == http.StatusTooManyRequests:
			c.pauseErrors(last.retryAfter)
			return last
		case last.Status != 0 && last.Status < 500:
			return last
		}
	}
	return last
}

// pauseErrors stops sending error events for d (a minute when the answer
// didn't say) and drops those waiting.
func (c *Client) pauseErrors(d time.Duration) {
	if d <= 0 {
		d = defaultSpikePause
	}
	q := &c.errs
	q.mu.Lock()
	q.pausedUntil = time.Now().Add(d)
	q.events = nil
	q.mu.Unlock()
}

// postErrors makes one try to url: the errors endpoint, or its /sessions.
func (c *Client) postErrors(ctx context.Context, url string, body []byte, events int) *Error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return &Error{Message: err.Error(), Events: events}
	}
	req.Header.Set("Authorization", "Bearer "+c.opts.PublicKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "viakite-go/"+Version)
	res, err := c.opts.HTTPClient.Do(req)
	if err != nil {
		c.debugf("could not reach Viakite: %v", err)
		return &Error{Message: "could not reach Viakite: " + err.Error(), Events: events}
	}
	defer func() { _ = res.Body.Close() }()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	c.debugf("%s: %d %s", url, res.StatusCode, answer)
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	e := &Error{Status: res.StatusCode, Events: events}
	var shape struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(answer, &shape) == nil {
		e.Code, e.Message = shape.Error.Code, shape.Error.Message
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.retryAfter = time.Duration(s) * time.Second
	}
	return e
}

// recordingWriter remembers whether the handler started its answer, so
// Middleware knows whether it may still answer 500.
type recordingWriter struct {
	http.ResponseWriter
	wrote bool
}

func (w *recordingWriter) WriteHeader(status int) {
	w.wrote = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *recordingWriter) Write(b []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the server's writer.
func (w *recordingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush keeps streaming handlers working through the middleware.
func (w *recordingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.wrote = true
		f.Flush()
	}
}

// Hijack keeps WebSocket upgrades working through the middleware.
func (w *recordingWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	w.wrote = true
	return h.Hijack()
}
