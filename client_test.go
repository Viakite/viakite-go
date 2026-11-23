package viakite

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

const testKey = "sk_test_us_abcdefghijklmnopqrstuvwxyz234567"

// fakeAPI records every batch and answers each request with the next status
// (the last one repeats).
type fakeAPI struct {
	mu       sync.Mutex
	batches  [][]map[string]any
	headers  []http.Header
	statuses []int
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var batch []map[string]any
	_ = json.NewDecoder(r.Body).Decode(&batch)
	f.mu.Lock()
	f.batches = append(f.batches, batch)
	f.headers = append(f.headers, r.Header.Clone())
	status := http.StatusAccepted
	if n := len(f.batches); len(f.statuses) > 0 {
		status = f.statuses[min(n-1, len(f.statuses)-1)]
	}
	f.mu.Unlock()
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "2")
	}
	w.WriteHeader(status)
	if status == http.StatusAccepted {
		_, _ = w.Write([]byte(`{"accepted":1,"dropped":0}`))
		return
	}
	_, _ = w.Write([]byte(`{"error":{"code":"code_x","message":"no"}}`))
}

func (f *fakeAPI) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.batches)
}

// newTestClient starts a fake API and a client sending to it, with no
// timer and no real waits between retries.
func newTestClient(t *testing.T, o Options, statuses ...int) (*Client, *fakeAPI, *[]time.Duration) {
	t.Helper()
	api := &fakeAPI{statuses: statuses}
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	o.SecretKey, o.Project, o.Endpoint = testKey, "prj_1", srv.URL+"/v1/events"
	if o.FlushInterval == 0 {
		o.FlushInterval = -1
	}
	c, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	waits := &[]time.Duration{}
	c.sleep = func(_ context.Context, d time.Duration) error {
		*waits = append(*waits, d)
		return nil
	}
	t.Cleanup(func() { _ = c.Shutdown(context.Background()) })
	return c, api, waits
}

func TestTrackAndIdentify(t *testing.T) {
	c, api, _ := newTestClient(t, Options{})
	at := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	if err := c.Track(Event{Name: "Purchase", Props: Props{"revenue": 49, "currency": "USD"}, UserID: "u_1",
		IP: "203.0.113.9", UserAgent: "Mozilla/5.0", URL: "https://acme.com/checkout", Timestamp: at}); err != nil {
		t.Fatal(err)
	}
	if err := c.Identify(Identify{UserID: "u_1", Traits: Props{"plan": "pro"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.count() != 1 || len(api.batches[0]) != 2 {
		t.Fatalf("batches = %v, want one with both events", api.batches)
	}
	e, id := api.batches[0][0], api.batches[0][1]
	want := map[string]any{"type": "event", "project": "prj_1", "name": "Purchase", "user_id": "u_1",
		"ip": "203.0.113.9", "user_agent": "Mozilla/5.0", "url": "https://acme.com/checkout", "ts": float64(at.UnixMilli())}
	for k, v := range want {
		if e[k] != v {
			t.Errorf("%s = %v, want %v", k, e[k], v)
		}
	}
	if props, _ := e["props"].(map[string]any); props["revenue"] != float64(49) {
		t.Errorf("props = %v", e["props"])
	}
	if !regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{26}$`).MatchString(e["id"].(string)) || e["sent"] == nil {
		t.Errorf("id %v, sent %v", e["id"], e["sent"])
	}
	if id["type"] != "identify" || id["user_id"] != "u_1" {
		t.Errorf("identify = %v", id)
	}
	h := api.headers[0]
	if h.Get("Authorization") != "Bearer "+testKey || h.Get("Content-Type") != "application/json" ||
		!strings.HasPrefix(h.Get("User-Agent"), "viakite-go/") {
		t.Errorf("headers = %v", h)
	}
}

func TestTrackRefusesBadInput(t *testing.T) {
	c, api, _ := newTestClient(t, Options{MaxQueueSize: 1})
	if err := c.Track(Event{}); !errors.Is(err, ErrNoName) {
		t.Errorf("no name: %v", err)
	}
	if err := c.Identify(Identify{}); !errors.Is(err, ErrNoUserID) {
		t.Errorf("no user id: %v", err)
	}
	_ = c.Track(Event{Name: "A"})
	if err := c.Track(Event{Name: "B"}); !errors.Is(err, ErrQueueFull) {
		t.Errorf("queue full: %v", err)
	}
	_ = c.Shutdown(context.Background())
	if err := c.Track(Event{Name: "C"}); !errors.Is(err, ErrShutDown) {
		t.Errorf("after shutdown: %v", err)
	}
	if api.count() != 1 || len(api.batches[0]) != 1 {
		t.Errorf("shutdown sent %v, want the one waiting event", api.batches)
	}
}

func TestBatches(t *testing.T) {
	c, api, _ := newTestClient(t, Options{FlushAt: 100})
	for range 250 {
		_ = c.Track(Event{Name: "E"})
	}
	_ = c.Flush(context.Background())
	var sizes []int
	for _, b := range api.batches {
		sizes = append(sizes, len(b))
	}
	if len(sizes) != 3 || sizes[0] != 100 || sizes[1] != 100 || sizes[2] != 50 {
		t.Fatalf("batch sizes = %v, want 100, 100, 50", sizes)
	}
}

func TestSendsWhenFlushAtWait(t *testing.T) {
	c, api, _ := newTestClient(t, Options{FlushAt: 2})
	_ = c.Track(Event{Name: "A"})
	_ = c.Track(Event{Name: "B"})
	waitFor(t, func() bool { return api.count() == 1 })
}

func TestSendsEveryInterval(t *testing.T) {
	c, api, _ := newTestClient(t, Options{FlushInterval: 20 * time.Millisecond})
	_ = c.Track(Event{Name: "A"})
	waitFor(t, func() bool { return api.count() == 1 })
}

func TestRetries(t *testing.T) {
	c, api, waits := newTestClient(t, Options{}, 503, 429, 202)
	_ = c.Track(Event{Name: "A", ID: "evt_1"})
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.count() != 3 || len(*waits) != 2 || (*waits)[1] != 2*time.Second {
		t.Fatalf("%d tries, waits %v; want 3 tries and the 429's 2 s", api.count(), *waits)
	}
	for _, b := range api.batches {
		if b[0]["id"] != "evt_1" {
			t.Fatalf("a retry changed the id: %v", b[0]["id"])
		}
	}
}

func TestGivesUp(t *testing.T) {
	c, api, _ := newTestClient(t, Options{MaxRetries: 2}, 500)
	_ = c.Track(Event{Name: "A"})
	err := c.Flush(context.Background())
	var e *Error
	if !errors.As(err, &e) || e.Status != 500 || e.Code != "code_x" || api.count() != 3 {
		t.Fatalf("err %v after %d tries; want a 500 after 3", err, api.count())
	}

	c, api, _ = newTestClient(t, Options{}, 401)
	_ = c.Track(Event{Name: "A"})
	if err := c.Flush(context.Background()); !errors.As(err, &e) || e.Status != 401 || api.count() != 1 {
		t.Fatalf("401: err %v after %d tries; want no retry", err, api.count())
	}
}

func TestBackgroundFailuresGoToOnError(t *testing.T) {
	var mu sync.Mutex
	var got []error
	onError := func(err error) { mu.Lock(); got = append(got, err); mu.Unlock() }
	c, _, _ := newTestClient(t, Options{FlushAt: 1, OnError: onError}, 401)
	_ = c.Track(Event{Name: "A"})
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 1 })
}

func TestBackoff(t *testing.T) {
	for n, most := range map[int]time.Duration{1: 500 * time.Millisecond, 2: time.Second, 3: 2 * time.Second, 30: 30 * time.Second} {
		if d := backoff(n, 0); d < most/2 || d > most {
			t.Errorf("backoff(%d) = %v, want %v to %v", n, d, most/2, most)
		}
	}
	if d := backoff(1, 5*time.Minute); d != time.Minute {
		t.Errorf("Retry-After capped at %v, want a minute", d)
	}
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
