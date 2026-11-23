package viakite

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// MaxBatch is the most events one request carries (the API's limit).
const MaxBatch = 100

// Options set up a Client. SecretKey and Project are required; every other
// field has a default.
type Options struct {
	// SecretKey is a secret key (sk_live_… or sk_test_…) with the
	// analytics.send scope. Keep it on your server.
	SecretKey string
	// Project is the project's id, prj_….
	Project string
	// Endpoint sends to another address, such as a proxy. Default: the
	// key's region, https://<region>.e.<Domain>/v1/events.
	Endpoint string
	// FlushAt sends once this many events wait. Default 20, at most 100.
	FlushAt int
	// FlushInterval sends what waits this often. Default 10 s; a negative
	// value turns the timer off.
	FlushInterval time.Duration
	// MaxRetries is how many times a failed request is tried again after a
	// network error, a timeout, 429 or 5xx. Default 3; a negative value
	// turns retries off.
	MaxRetries int
	// Timeout is how long one request may take. Default 10 s.
	Timeout time.Duration
	// MaxQueueSize is the most events that may wait; Track and Identify
	// answer ErrQueueFull past it. Default 10000.
	MaxQueueSize int
	// OnError hears about events the background sender couldn't send, after
	// every retry. Default: the standard logger.
	OnError func(error)
	// HTTPClient sends the requests. Default: a client with Timeout.
	HTTPClient *http.Client
	// Debug logs every request and answer with the standard logger.
	Debug bool
}

var keyPattern = regexp.MustCompile(`^sk_(live|test)_([a-z]{2})_[a-z0-9]+$`)

var projectPattern = regexp.MustCompile(`^prj_[A-Za-z0-9]+$`)

// resolve checks the options and fills the defaults.
func (o Options) resolve() (Options, error) {
	o.SecretKey = strings.TrimSpace(o.SecretKey)
	m := keyPattern.FindStringSubmatch(o.SecretKey)
	if m == nil {
		return o, errors.New("viakite: SecretKey must be a secret key, sk_live_… or sk_test_… (Settings → API keys)")
	}
	o.Project = strings.TrimSpace(o.Project)
	if !projectPattern.MatchString(o.Project) {
		return o, errors.New("viakite: Project must be the project's id, prj_…")
	}
	if o.Endpoint == "" {
		o.Endpoint = fmt.Sprintf("https://%s.e.%s/v1/events", m[2], Domain)
	}
	if o.FlushAt <= 0 {
		o.FlushAt = 20
	}
	o.FlushAt = min(o.FlushAt, MaxBatch)
	if o.FlushInterval == 0 {
		o.FlushInterval = 10 * time.Second
	}
	if o.MaxRetries == 0 {
		o.MaxRetries = 3
	}
	o.MaxRetries = max(o.MaxRetries, 0)
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Second
	}
	if o.MaxQueueSize <= 0 {
		o.MaxQueueSize = 10000
	}
	if o.OnError == nil {
		o.OnError = func(err error) { log.Printf("viakite: %v", err) }
	}
	if o.HTTPClient == nil {
		o.HTTPClient = &http.Client{Timeout: o.Timeout}
	}
	return o, nil
}
