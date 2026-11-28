package viakite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Logs sends log lines to Viakite Logs from a server. It is safe for use by
// many goroutines. Make one with NewLogs and call Close before the program
// exits, or the lines still waiting are lost. A log call never blocks on the
// network and never panics: lines wait in memory and go in batches.
type Logs struct {
	core  *logsCore
	attrs []slog.Attr // from With, on every line of this logger
}

// logsCore is the queue and sender a Logs and all its children share.
type logsCore struct {
	cfg logsConfig

	mu       sync.Mutex
	queue    []json.RawMessage
	dropped  uint64 // lines dropped since the last report
	total    uint64 // lines dropped in all
	closed   bool
	sending  sync.Mutex // one batch on the wire at a time
	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// logLine is one line as POST /v1/logs takes it.
type logLine struct {
	Timestamp   string         `json:"timestamp"`
	Level       string         `json:"level"`
	Message     string         `json:"message,omitempty"`
	Service     string         `json:"service,omitempty"`
	Environment string         `json:"environment,omitempty"`
	Release     string         `json:"release,omitempty"`
	Host        string         `json:"host,omitempty"`
	Source      string         `json:"source"`
	TraceID     string         `json:"trace_id,omitempty"`
	SpanID      string         `json:"span_id,omitempty"`
	Attributes  map[string]any `json:"attributes,omitempty"`
}

// NewLogs checks the project's public key (pk_live_… or pk_test_…) and the
// options, and starts the background sender.
func NewLogs(publicKey string, opts ...LogsOption) (*Logs, error) {
	cfg, err := resolveLogsConfig(publicKey, opts)
	if err != nil {
		return nil, err
	}
	core := &logsCore{cfg: cfg, wake: make(chan struct{}, 1),
		stop: make(chan struct{}), done: make(chan struct{})}
	go core.loop()
	return &Logs{core: core}, nil
}

// Trace logs a line at the trace level. attrs are key/value pairs, as with
// log/slog ("order", 42), or slog.Attr values.
func (l *Logs) Trace(ctx context.Context, msg string, attrs ...any) {
	l.Log(ctx, LevelTrace, msg, attrs...)
}

// Debug logs a line at the debug level.
func (l *Logs) Debug(ctx context.Context, msg string, attrs ...any) {
	l.Log(ctx, LevelDebug, msg, attrs...)
}

// Info logs a line at the info level.
func (l *Logs) Info(ctx context.Context, msg string, attrs ...any) {
	l.Log(ctx, LevelInfo, msg, attrs...)
}

// Warn logs a line at the warn level.
func (l *Logs) Warn(ctx context.Context, msg string, attrs ...any) {
	l.Log(ctx, LevelWarn, msg, attrs...)
}

// Error logs a line at the error level.
func (l *Logs) Error(ctx context.Context, msg string, attrs ...any) {
	l.Log(ctx, LevelError, msg, attrs...)
}

// Fatal logs a line at the fatal level. Unlike log.Fatal it does not exit
// the program; call Close first if you exit after it.
func (l *Logs) Fatal(ctx context.Context, msg string, attrs ...any) {
	l.Log(ctx, LevelFatal, msg, attrs...)
}

// Log logs a line at the given level. Lines below the minimum level
// (WithMinLevel) are dropped.
func (l *Logs) Log(ctx context.Context, level LogLevel, msg string, attrs ...any) {
	if l == nil || l.core == nil || level < l.core.cfg.minLevel {
		return
	}
	defer l.core.recoverLine()
	fields := flattenAttrs(nil, "", l.attrs)
	fields = flattenAttrs(fields, "", argsToAttrs(attrs))
	l.core.enqueue(ctx, time.Now(), level, msg, fields)
}

// With answers a child logger that adds attrs to every line. It shares the
// parent's queue, so Flush and Close on either cover both.
func (l *Logs) With(attrs ...any) *Logs {
	child := &Logs{core: l.core}
	child.attrs = append(append([]slog.Attr(nil), l.attrs...), argsToAttrs(attrs)...)
	return child
}

// Dropped is how many lines were dropped in all because the queue was full.
func (l *Logs) Dropped() uint64 {
	l.core.mu.Lock()
	defer l.core.mu.Unlock()
	return l.core.total
}

// Flush sends every line waiting now and returns once they are sent or have
// failed for good. It returns the failures, joined.
func (l *Logs) Flush(ctx context.Context) error {
	return l.core.flush(ctx)
}

// Close stops the background sender and sends what waits. Lines logged
// after it are dropped. ctx bounds how long it may take.
func (l *Logs) Close(ctx context.Context) error {
	c := l.core
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.done
	return c.flush(ctx)
}

// recoverLine keeps a log call from panicking: a value whose encoding
// panics loses its line, and the error handler hears why. Call it deferred.
func (c *logsCore) recoverLine() {
	if r := recover(); r != nil {
		c.cfg.onError(fmt.Errorf("viakite: log line dropped: %v", r))
	}
}

// enqueue builds the line, encodes it and adds it to the queue, dropping
// the oldest line when the queue is full.
func (c *logsCore) enqueue(ctx context.Context, at time.Time, level LogLevel, msg string, fields []field) {
	line := logLine{Timestamp: at.UTC().Format(time.RFC3339Nano), Level: level.String(), Message: msg,
		Service: c.cfg.service, Environment: c.cfg.environment, Release: c.cfg.release,
		Host: c.cfg.host, Source: "go"}
	if c.cfg.traceContext != nil && ctx != nil {
		line.TraceID, line.SpanID = c.cfg.traceContext(ctx)
	}
	line.Attributes = fieldsToMap(fields, &line)
	b, err := json.Marshal(line)
	if err != nil {
		c.cfg.onError(fmt.Errorf("viakite: log line dropped: %w", err))
		return
	}
	c.push(b)
}

// push adds one encoded line and wakes the sender once FlushAt lines wait.
func (c *logsCore) push(b json.RawMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if len(c.queue) >= c.cfg.maxQueue {
		c.queue[0] = nil
		c.queue = c.queue[1:]
		c.dropped++
		c.total++
	}
	c.queue = append(c.queue, b)
	if len(c.queue) >= c.cfg.flushAt {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
}

// next takes the next batch off the queue: up to FlushAt lines and about
// 1 MB. It also answers how many lines were dropped since it last asked.
func (c *logsCore) next() ([]json.RawMessage, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	size, n := 2, 0
	for n < len(c.queue) && n < c.cfg.flushAt {
		size += len(c.queue[n]) + 1
		if n > 0 && size > maxLogsBatchBytes {
			break
		}
		n++
	}
	batch := append([]json.RawMessage(nil), c.queue[:n]...)
	c.queue = c.queue[n:]
	dropped := c.dropped
	c.dropped = 0
	return batch, dropped
}

// flush sends batches until the queue is empty.
func (c *logsCore) flush(ctx context.Context) error {
	c.sending.Lock()
	defer c.sending.Unlock()
	var errs []error
	for {
		batch, dropped := c.next()
		if dropped > 0 {
			c.cfg.onError(fmt.Errorf("viakite: %d log line(s) dropped: the queue was full", dropped))
		}
		if len(batch) == 0 {
			return errors.Join(errs...)
		}
		if err := c.send(ctx, batch); err != nil {
			errs = append(errs, err)
		}
	}
}

// loop sends in the background: when FlushAt lines wait and every
// interval, until Close. Failures go to the error handler.
func (c *logsCore) loop() {
	defer close(c.done)
	var tick <-chan time.Time
	if c.cfg.interval > 0 {
		t := time.NewTicker(c.cfg.interval)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-c.stop:
			return
		case <-c.wake:
		case <-tick:
		}
		if err := c.flush(context.Background()); err != nil {
			c.cfg.onError(err)
		}
	}
}
