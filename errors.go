package viakite

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ErrorLevel is how serious an error event is.
type ErrorLevel string

// The levels Viakite Errors knows.
const (
	ErrorLevelFatal   ErrorLevel = "fatal"
	ErrorLevelError   ErrorLevel = "error"
	ErrorLevelWarning ErrorLevel = "warning"
	ErrorLevelInfo    ErrorLevel = "info"
	ErrorLevelDebug   ErrorLevel = "debug"
)

// ErrorOption adds something to one error event: the user, tags, extra
// data, a fingerprint, a trace or the request it happened in.
type ErrorOption func(*errorEvent)

// WithUser ties the event to your own id for the signed-in user, never an
// e-mail address. It is how Errors counts the users an issue affects.
func WithUser(id string) ErrorOption {
	return func(e *errorEvent) {
		if id != "" {
			e.User = &errorUser{ID: id}
		}
	}
}

// WithTags adds tags (up to 50) that the dashboard can filter by.
func WithTags(tags map[string]string) ErrorOption {
	return func(e *errorEvent) {
		if len(tags) == 0 {
			return
		}
		if e.Tags == nil {
			e.Tags = make(map[string]string, len(tags))
		}
		for k, v := range tags {
			e.Tags[k] = v
		}
	}
}

// WithExtra adds free-form data shown with the event.
func WithExtra(extra map[string]any) ErrorOption {
	return func(e *errorEvent) {
		if len(extra) == 0 {
			return
		}
		if e.Extra == nil {
			e.Extra = make(map[string]any, len(extra))
		}
		for k, v := range extra {
			e.Extra[k] = v
		}
	}
}

// WithFingerprint overrides how the event is grouped into an issue. The
// part "{{ default }}" stands for the usual grouping.
func WithFingerprint(parts ...string) ErrorOption {
	return func(e *errorEvent) { e.Fingerprint = append([]string(nil), parts...) }
}

// WithTrace links the event to a trace and span, so it shows next to
// their log lines.
func WithTrace(traceID, spanID string) ErrorOption {
	return func(e *errorEvent) { e.TraceID, e.SpanID = traceID, spanID }
}

// WithRequest records the incoming request the error happened in: its
// method, full URL (the query is kept; the server masks secrets in it) and
// User-Agent. No other header is sent.
func WithRequest(r *http.Request) ErrorOption {
	return func(e *errorEvent) {
		if r == nil {
			return
		}
		req := &errorRequest{Method: r.Method, URL: requestURL(r)}
		if ua := r.UserAgent(); ua != "" {
			req.Headers = map[string]string{"User-Agent": ua}
		}
		e.Request = req
		e.req = r
	}
}

// CaptureError queues err for Viakite Errors with the stack where it was
// captured and the chain of errors it wraps, and returns the event's id
// (32 hex characters). It returns "" when err is nil or the event was not
// queued: the client is shut down, the queue is full, or the project is
// over its spike limit. ctx is the caller's: when it is (or WithRequest
// names) a request Middleware is serving, that request counts as errored
// for release health.
func (c *Client) CaptureError(ctx context.Context, err error, opts ...ErrorOption) string {
	if err == nil {
		return ""
	}
	e := c.newErrorEvent(ErrorLevelError, opts)
	c.markErrored(ctx, e.req)
	e.Exception = exceptionChain(err, callerFrames(), mechanism{Type: "generic", Handled: true})
	return c.addError(e)
}

// CaptureMessage queues a message, without a stack, at the given level
// (ErrorLevelInfo when empty) and returns the event's id, or "" when it was not
// queued.
func (c *Client) CaptureMessage(ctx context.Context, msg string, level ErrorLevel, opts ...ErrorOption) string {
	if msg == "" {
		return ""
	}
	if level == "" {
		level = ErrorLevelInfo
	}
	e := c.newErrorEvent(level, opts)
	e.Message = msg
	return c.addError(e)
}

// Recover captures a panic, sends it at once and panics again with the
// same value, so the program still stops as it would have. Defer it
// directly, at the top of main or of a goroutine:
//
//	defer client.Recover(ctx)
//
// The send waits at most Options.Timeout, even when ctx is cancelled.
func (c *Client) Recover(ctx context.Context) {
	v := recover()
	if v == nil {
		return
	}
	c.capturePanic(v, ErrorLevelFatal)
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.Timeout)
	c.sending.Lock()
	_ = c.flushErrors(flushCtx)
	c.sending.Unlock()
	cancel()
	panic(v)
}

// Middleware captures panics in next's handlers with the request's method,
// URL and User-Agent, and answers 500 when the handler wrote nothing yet.
// It also counts every request for release health (errors_sessions.go):
// a panic makes it crashed, a CaptureError with its context or
// WithRequest(r) errored; Options.DisableSessions turns that off.
//
// It does not panic again: net/http would only recover the panic itself,
// log it a second time and cut the connection, so the client would get no
// answer at all instead of a 500. The server goes on serving either way.
// http.ErrAbortHandler is the one exception: it is net/http's way to abort
// a response on purpose, not a bug, so it is passed on and not captured.
func (c *Client) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r, session := c.beginSession(r)
		defer c.endSession(session)
		rw := &recordingWriter{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(v)
			}
			session.mark(outcomeCrashed)
			c.capturePanic(v, ErrorLevelError, WithRequest(r))
			if !rw.wrote {
				http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(rw, r)
	})
}

// capturePanic queues a recovered panic, not handled by the program, with
// the stack of the function that panicked.
func (c *Client) capturePanic(v any, level ErrorLevel, opts ...ErrorOption) string {
	e := c.newErrorEvent(level, opts)
	m := mechanism{Type: "panic", Handled: false}
	frames := panicFrames()
	if err, ok := v.(error); ok {
		e.Exception = exceptionChain(err, frames, m)
	} else {
		e.Exception = []exception{{Type: "panic", Value: fmt.Sprint(v), Mechanism: &m,
			Stacktrace: stacktraceOf(frames)}}
	}
	return c.addError(e)
}

// newErrorEvent fills what every event carries, then applies the options.
func (c *Client) newErrorEvent(level ErrorLevel, opts []ErrorOption) *errorEvent {
	e := &errorEvent{
		EventID:     newEventID(),
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Platform:    "go",
		Level:       string(level),
		Release:     c.opts.Release,
		Environment: c.opts.Environment,
		ServerName:  hostname(),
		Contexts:    runtimeContext(),
		SDK:         errorSDK{Name: "viakite.go", Version: Version},
	}
	for _, o := range opts {
		if o != nil {
			o(e)
		}
	}
	return e
}

// newEventID makes 32 random hex characters, the id the server keeps an
// event by, so a retried request stores it once.
func newEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// requestURL rebuilds the full address of an incoming request.
func requestURL(r *http.Request) string {
	if r.URL != nil && r.URL.IsAbs() {
		return r.URL.String()
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	uri := r.RequestURI
	if uri == "" && r.URL != nil {
		uri = r.URL.RequestURI()
	}
	return scheme + "://" + r.Host + uri
}
