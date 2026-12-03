package viakite

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// sessionInterval is how often the finished minutes are sent.
const sessionInterval = time.Minute

// maxSessionRetries is how many times a failed sessions send is tried
// again, at most.
const maxSessionRetries = 2

// The ways a request can end, from healthy to worst.
const (
	outcomeExited int32 = iota
	outcomeErrored
	outcomeCrashed
)

// sessionKey is the context key Middleware keeps a request's outcome under.
type sessionKey struct{}

// requestSession is the outcome of one request Middleware is serving.
type requestSession struct{ outcome atomic.Int32 }

// mark makes the outcome worse, never better. A nil session is ignored.
func (s *requestSession) mark(outcome int32) {
	if s == nil {
		return
	}
	for {
		cur := s.outcome.Load()
		if cur >= outcome || s.outcome.CompareAndSwap(cur, outcome) {
			return
		}
	}
}

// sessionBucket is one minute of requests as POST <errors>/sessions takes it.
type sessionBucket struct {
	Started  string `json:"started"`
	Exited   int    `json:"exited"`
	Errored  int    `json:"errored"`
	Abnormal int    `json:"abnormal"`
	Crashed  int    `json:"crashed"`
}

// sessionCounter counts the requests Middleware served, per minute, for
// release health.
type sessionCounter struct {
	mu      sync.Mutex
	buckets map[string]*sessionBucket
	ticker  sync.Once
	now     func() time.Time // tests replace it
}

// sessionsOn says whether requests are counted: errors are sent (a public
// key is set) and Options.DisableSessions is false.
func (c *Client) sessionsOn() bool { return c.opts.PublicKey != "" && !c.opts.DisableSessions }

// beginSession starts counting r and returns r with its session in the
// context, or r and nil when sessions are off.
func (c *Client) beginSession(r *http.Request) (*http.Request, *requestSession) {
	if !c.sessionsOn() {
		return r, nil
	}
	s := &requestSession{}
	return r.WithContext(context.WithValue(r.Context(), sessionKey{}, s)), s
}

// markErrored marks the request a captured error happened in as errored:
// the one in ctx, or the one WithRequest named.
func (c *Client) markErrored(ctx context.Context, req *http.Request) {
	if ctx != nil {
		s, _ := ctx.Value(sessionKey{}).(*requestSession)
		s.mark(outcomeErrored)
	}
	if req != nil {
		s, _ := req.Context().Value(sessionKey{}).(*requestSession)
		s.mark(outcomeErrored)
	}
}

// endSession adds a finished request to the minute it ended in and starts
// the goroutine that sends the finished minutes, once.
func (c *Client) endSession(s *requestSession) {
	if s == nil {
		return
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return
	}
	sc := &c.sessions
	sc.mu.Lock()
	if sc.buckets == nil {
		sc.buckets = map[string]*sessionBucket{}
	}
	started := minuteOf(sc.clock())
	b := sc.buckets[started]
	if b == nil {
		b = &sessionBucket{Started: started}
		sc.buckets[started] = b
	}
	switch s.outcome.Load() {
	case outcomeCrashed:
		b.Crashed++
	case outcomeErrored:
		b.Errored++
	default:
		b.Exited++
	}
	sc.mu.Unlock()
	sc.ticker.Do(func() { go c.sessionLoop() })
}

// sessionLoop sends the finished minutes every minute until Shutdown.
func (c *Client) sessionLoop() {
	t := time.NewTicker(sessionInterval)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			if err := c.flushSessions(context.Background(), false); err != nil {
				c.opts.OnError(err)
			}
		}
	}
}

// flushSessions sends the finished minutes, or every minute when all is
// true (on Shutdown), up to 100 per request.
func (c *Client) flushSessions(ctx context.Context, all bool) error {
	sc := &c.sessions
	sc.mu.Lock()
	current := minuteOf(sc.clock())
	var done []sessionBucket
	for k, b := range sc.buckets {
		if all || k != current {
			done = append(done, *b)
			delete(sc.buckets, k)
		}
	}
	sc.mu.Unlock()
	sort.Slice(done, func(i, j int) bool { return done[i].Started < done[j].Started })
	var errs []error
	for len(done) > 0 {
		n := min(len(done), MaxBatch)
		if err := c.sendSessions(ctx, done[:n]); err != nil {
			errs = append(errs, err)
		}
		done = done[n:]
	}
	return errors.Join(errs...)
}

// sendSessions posts one batch of minutes. Network errors and 5xx are
// tried again (twice at most); any other answer is final.
func (c *Client) sendSessions(ctx context.Context, batch []sessionBucket) error {
	attrs := map[string]string{}
	if c.opts.Release != "" {
		attrs["release"] = c.opts.Release
	}
	if c.opts.Environment != "" {
		attrs["environment"] = c.opts.Environment
	}
	body, err := json.Marshal(map[string]any{"attrs": attrs, "aggregates": batch})
	if err != nil {
		return &Error{Status: 400, Code: "bad_request", Message: err.Error(), Events: len(batch)}
	}
	var last *Error
	for attempt := 0; attempt <= min(c.opts.MaxRetries, maxSessionRetries); attempt++ {
		if attempt > 0 {
			if err := c.sleep(ctx, backoff(attempt, 0)); err != nil {
				return &Error{Message: err.Error(), Events: len(batch)}
			}
		}
		last = c.postErrors(ctx, c.opts.ErrorsEndpoint+"/sessions", body, len(batch))
		if last == nil {
			return nil
		}
		if last.Status != 0 && last.Status < 500 {
			return last
		}
	}
	return last
}

func (sc *sessionCounter) clock() time.Time {
	if sc.now != nil {
		return sc.now()
	}
	return time.Now()
}

// minuteOf is the start of the minute t falls in, in RFC 3339.
func minuteOf(t time.Time) string { return t.UTC().Truncate(time.Minute).Format(time.RFC3339) }
