package viakite

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const testPublicKey = "pk_test_eu_abcdefghijklmnopqrstuvwxyz234567"

// logsAPI records every request to /v1/logs and answers each with the next
// status (the last one repeats).
type logsAPI struct {
	mu       sync.Mutex
	batches  [][]map[string]any
	headers  []http.Header
	sizes    []int
	statuses []int
}

func (a *logsAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body = zr
	}
	raw, _ := io.ReadAll(body)
	var batch []map[string]any
	_ = json.Unmarshal(raw, &batch)
	a.mu.Lock()
	a.batches = append(a.batches, batch)
	a.headers = append(a.headers, r.Header.Clone())
	a.sizes = append(a.sizes, len(raw))
	status := http.StatusAccepted
	if n := len(a.batches); len(a.statuses) > 0 {
		status = a.statuses[min(n-1, len(a.statuses)-1)]
	}
	a.mu.Unlock()
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "7")
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"error":{"code":"invalid_logs","message":"no"}}`))
}

func (a *logsAPI) lines() []map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []map[string]any
	for _, b := range a.batches {
		out = append(out, b...)
	}
	return out
}

// logsHarness is a Logs sending to a fake API, with no timer and no real
// waits between retries.
type logsHarness struct {
	logs  *Logs
	api   *logsAPI
	mu    sync.Mutex
	waits []time.Duration
	errs  []error
}

func (h *logsHarness) errors() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]error(nil), h.errs...)
}

func (h *logsHarness) waitsSoFar() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]time.Duration(nil), h.waits...)
}

func newTestLogs(t *testing.T, statuses []int, opts ...LogsOption) *logsHarness {
	t.Helper()
	h := &logsHarness{api: &logsAPI{statuses: statuses}}
	srv := httptest.NewServer(h.api)
	t.Cleanup(srv.Close)
	base := []LogsOption{
		WithLogsEndpoint(srv.URL + "/v1/logs"),
		WithFlushInterval(-1),
		WithService("api"),
		WithLogsErrorHandler(func(err error) {
			h.mu.Lock()
			h.errs = append(h.errs, err)
			h.mu.Unlock()
		}),
		func(c *logsConfig) {
			c.sleep = func(_ context.Context, d time.Duration) error {
				h.mu.Lock()
				h.waits = append(h.waits, d)
				h.mu.Unlock()
				return nil
			}
		},
	}
	logs, err := NewLogs(testPublicKey, append(base, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	h.logs = logs
	t.Cleanup(func() { _ = logs.Close(context.Background()) })
	return h
}

func TestLogsGzipOver8KB(t *testing.T) {
	h := newTestLogs(t, nil)
	h.logs.Info(context.Background(), "small")
	_ = h.logs.Flush(context.Background())
	h.logs.Info(context.Background(), strings.Repeat("x", 9000))
	_ = h.logs.Flush(context.Background())
	batches, headers, _ := h.api.snapshot()
	if headers[0].Get("Content-Encoding") != "" {
		t.Error("small body gzipped")
	}
	if headers[1].Get("Content-Encoding") != "gzip" || len(batches[1]) != 1 {
		t.Errorf("large body: encoding %q, %d lines", headers[1].Get("Content-Encoding"), len(batches[1]))
	}
}

func TestLogsBatchLimits(t *testing.T) {
	h := newTestLogs(t, nil, WithFlushAt(3))
	for i := 0; i < 7; i++ {
		h.logs.Info(context.Background(), "line")
	}
	_ = h.logs.Flush(context.Background())
	if n := len(h.api.lines()); n != 7 {
		t.Fatalf("got %d lines", n)
	}
	batches, _, _ := h.api.snapshot()
	for _, b := range batches {
		if len(b) > 3 {
			t.Errorf("batch of %d over FlushAt", len(b))
		}
	}
	h2 := newTestLogs(t, nil)
	big := strings.Repeat("y", 300<<10)
	for i := 0; i < 5; i++ {
		h2.logs.Info(context.Background(), big)
	}
	_ = h2.logs.Flush(context.Background())
	_, _, sizes := h2.api.snapshot()
	for _, size := range sizes {
		if size > maxLogsBatchBytes {
			t.Errorf("request of %d bytes over 1 MB", size)
		}
	}
}

func TestLogsRetryThenSuccess(t *testing.T) {
	h := newTestLogs(t, []int{503, 429, 202})
	h.logs.Error(context.Background(), "boom")
	if err := h.logs.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w := h.waitsSoFar(); h.api.count() != 3 || len(w) != 2 || w[0] != time.Second || w[1] != 7*time.Second {
		t.Errorf("tries = %d, waits = %v", h.api.count(), w)
	}
	h2 := newTestLogs(t, []int{500})
	h2.logs.Error(context.Background(), "boom")
	err := h2.logs.Flush(context.Background())
	var le *LogsError
	if !errors.As(err, &le) || le.Status != 500 || h2.api.count() != 4 {
		t.Errorf("err = %v, tries = %d", err, h2.api.count())
	}
	if w := h2.waitsSoFar(); len(w) != 3 || w[0] != time.Second || w[1] != 2*time.Second || w[2] != 4*time.Second {
		t.Errorf("waits = %v", w)
	}
}

func TestLogsDropOn400(t *testing.T) {
	h := newTestLogs(t, []int{400, 202}, WithFlushAt(1))
	h.logs.Info(context.Background(), "first")
	deadline := time.Now().Add(5 * time.Second)
	for len(h.errors()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	errs := h.errors()
	var le *LogsError
	if len(errs) != 1 || !errors.As(errs[0], &le) || le.Status != 400 || !strings.Contains(le.Error(), "invalid_logs") {
		t.Fatalf("errors = %v", errs)
	}
	_ = h.logs.Flush(context.Background())
	if h.api.count() != 1 {
		t.Errorf("400 retried: %d tries", h.api.count())
	}
}

// snapshot copies what the fake API recorded.
func (a *logsAPI) snapshot() ([][]map[string]any, []http.Header, []int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([][]map[string]any(nil), a.batches...), append([]http.Header(nil), a.headers...),
		append([]int(nil), a.sizes...)
}

func (a *logsAPI) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.batches)
}
