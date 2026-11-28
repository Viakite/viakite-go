package viakite

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// LogLevel is how serious a log line is, from LevelTrace to LevelFatal.
type LogLevel int

// The six levels Viakite Logs stores, least serious first.
const (
	LevelTrace LogLevel = iota
	LevelDebug
	LevelInfo
	LevelWarn
	LevelError
	LevelFatal
)

// String gives the level's name as sent: "trace", "debug", "info", "warn",
// "error" or "fatal".
func (l LogLevel) String() string {
	switch {
	case l <= LevelTrace:
		return "trace"
	case l == LevelDebug:
		return "debug"
	case l == LevelInfo:
		return "info"
	case l == LevelWarn:
		return "warn"
	case l == LevelError:
		return "error"
	}
	return "fatal"
}

// The defaults and limits of a Logs sender.
const (
	defaultLogsFlushAt  = 100
	maxLogsFlushAt      = 1000
	defaultLogsInterval = 2 * time.Second
	defaultLogsMaxQueue = 10000
)

// LogsOption changes one setting of NewLogs.
type LogsOption func(*logsConfig)

// logsConfig is what NewLogs works with once the options are applied.
type logsConfig struct {
	key, endpoint        string
	service, environment string
	release, host        string
	flushAt, maxQueue    int
	interval             time.Duration
	minLevel             LogLevel
	httpClient           *http.Client
	onError              func(error)
	traceContext         func(context.Context) (traceID, spanID string)
	sleep                sleepFunc
}

// WithService names the service the lines come from. Default: the
// VIAKITE_SERVICE or OTEL_SERVICE_NAME variable, else the program's name.
func WithService(name string) LogsOption {
	return func(c *logsConfig) { c.service = strings.TrimSpace(name) }
}

// WithEnvironment sets the environment, such as "production". Default: the
// VIAKITE_ENVIRONMENT variable; with none, the server takes it from the key
// (live means production, test development).
func WithEnvironment(name string) LogsOption {
	return func(c *logsConfig) { c.environment = strings.TrimSpace(name) }
}

// WithRelease sets the release, such as a version or a commit. Default: the
// first of VIAKITE_RELEASE, GITHUB_SHA, RENDER_GIT_COMMIT and
// HEROKU_SLUG_COMMIT that is set.
func WithRelease(release string) LogsOption {
	return func(c *logsConfig) { c.release = strings.TrimSpace(release) }
}

// WithHost sets the host name. Default: the machine's host name.
func WithHost(host string) LogsOption {
	return func(c *logsConfig) { c.host = strings.TrimSpace(host) }
}

// WithLogsEndpoint sends to another address, such as a proxy. Default: the
// key's region, https://<region>.e.<Domain>/v1/logs.
func WithLogsEndpoint(url string) LogsOption {
	return func(c *logsConfig) { c.endpoint = strings.TrimSpace(url) }
}

// WithFlushAt sends once this many lines wait, and caps the lines in one
// request. Default 100, at most 1000.
func WithFlushAt(n int) LogsOption {
	return func(c *logsConfig) { c.flushAt = n }
}

// WithFlushInterval sends what waits this often. Default 2 s; a negative
// value turns the timer off, so lines go only at FlushAt, Flush and Close.
func WithFlushInterval(d time.Duration) LogsOption {
	return func(c *logsConfig) { c.interval = d }
}

// WithMaxQueue is the most lines that may wait. Past it the oldest line is
// dropped to make room, and the drop is counted. Default 10,000.
func WithMaxQueue(n int) LogsOption {
	return func(c *logsConfig) { c.maxQueue = n }
}

// WithMinLevel drops lines below this level before they are queued.
// Default LevelTrace: every line is sent.
func WithMinLevel(level LogLevel) LogsOption {
	return func(c *logsConfig) { c.minLevel = level }
}

// WithLogsHTTPClient sends the requests with this client. Default: a client
// with a 10 s timeout.
func WithLogsHTTPClient(client *http.Client) LogsOption {
	return func(c *logsConfig) { c.httpClient = client }
}

// WithLogsErrorHandler hears about lines that could not be sent, after
// every retry, and about lines dropped because the queue was full.
// Default: the standard logger.
func WithLogsErrorHandler(fn func(error)) LogsOption {
	return func(c *logsConfig) { c.onError = fn }
}

// WithTraceContext reads the OpenTelemetry trace and span ids from the
// context of every log call, so lines link to their trace. Attributes named
// trace_id and span_id win over it.
func WithTraceContext(fn func(ctx context.Context) (traceID, spanID string)) LogsOption {
	return func(c *logsConfig) { c.traceContext = fn }
}

// regionOfPublicKey checks a public key's shape as the server does
// (pk_<live|test>_<region>_<32 characters>) and answers its region.
func regionOfPublicKey(key string) (string, error) {
	parts := strings.Split(key, "_")
	if len(parts) != 4 || parts[0] != "pk" || (parts[1] != "live" && parts[1] != "test") ||
		len(parts[2]) != 2 || len(parts[3]) != 32 {
		return "", errors.New("viakite: NewLogs needs the project's public key, pk_live_… or pk_test_… (Settings → API keys)")
	}
	return parts[2], nil
}

// resolveLogsConfig checks the key, applies the options and fills every
// default.
func resolveLogsConfig(publicKey string, opts []LogsOption) (logsConfig, error) {
	c := logsConfig{key: strings.TrimSpace(publicKey)}
	region, err := regionOfPublicKey(c.key)
	if err != nil {
		return c, err
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	if c.endpoint == "" {
		c.endpoint = fmt.Sprintf("https://%s.e.%s/v1/logs", region, Domain)
	}
	if c.flushAt <= 0 {
		c.flushAt = defaultLogsFlushAt
	}
	c.flushAt = min(c.flushAt, maxLogsFlushAt)
	if c.interval == 0 {
		c.interval = defaultLogsInterval
	}
	if c.maxQueue <= 0 {
		c.maxQueue = defaultLogsMaxQueue
	}
	if c.httpClient == nil {
		c.httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	if c.onError == nil {
		c.onError = func(err error) { log.Printf("viakite: %v", err) }
	}
	if c.sleep == nil {
		c.sleep = realSleep
	}
	c.fillFixedFields()
	return c, nil
}

// fillFixedFields takes service, environment, release and host from the
// environment when no option set them. A field nothing knows stays empty
// and is left out of the lines.
func (c *logsConfig) fillFixedFields() {
	if c.service == "" {
		c.service = firstEnv("VIAKITE_SERVICE", "OTEL_SERVICE_NAME")
	}
	if c.service == "" {
		c.service = programName()
	}
	if c.environment == "" {
		c.environment = firstEnv("VIAKITE_ENVIRONMENT")
	}
	if c.release == "" {
		c.release = firstEnv("VIAKITE_RELEASE", "GITHUB_SHA", "RENDER_GIT_COMMIT", "HEROKU_SLUG_COMMIT")
	}
	if c.host == "" {
		c.host, _ = os.Hostname()
	}
}

// firstEnv answers the first of the variables that is set and not blank.
func firstEnv(names ...string) string {
	for _, name := range names {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			return v
		}
	}
	return ""
}

// programName answers the running executable's base name, without .exe.
func programName() string {
	exe, err := os.Executable()
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(filepath.Base(exe), ".exe")
}
