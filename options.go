package viakite

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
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

	// PublicKey (pk_live_… or pk_test_…) is the key error events are sent
	// with; POST /v1/errors takes public keys only. Without it errors are
	// not sent. Default: VIAKITE_PUBLIC_KEY.
	PublicKey string
	// ErrorsEndpoint is where error events go. Default: Endpoint with its
	// last part, /events, changed to /errors (/errors is added when Endpoint
	// doesn't end in /events).
	ErrorsEndpoint string
	// Release and Environment are put on every error event. Default: the
	// VIAKITE_RELEASE and VIAKITE_ENV environment variables.
	Release     string
	Environment string
	// DisableSessions turns release health off. Sessions are on by default
	// with errors: Middleware counts every request it serves, per minute, as
	// healthy, errored (CaptureError was called with its context or
	// WithRequest) or crashed (a panic), and sends the counts once a minute
	// and on Flush and Shutdown.
	DisableSessions bool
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
	o.resolveErrors()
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

// resolveErrors fills the error events' defaults from Endpoint and the
// environment.
func (o *Options) resolveErrors() {
	o.PublicKey = strings.TrimSpace(o.PublicKey)
	if o.PublicKey == "" {
		o.PublicKey = strings.TrimSpace(os.Getenv("VIAKITE_PUBLIC_KEY"))
	}
	if o.ErrorsEndpoint == "" {
		o.ErrorsEndpoint = strings.TrimSuffix(o.Endpoint, "/events") + "/errors"
	}
	if o.Release == "" {
		o.Release = os.Getenv("VIAKITE_RELEASE")
	}
	if o.Environment == "" {
		o.Environment = os.Getenv("VIAKITE_ENV")
	}
}
