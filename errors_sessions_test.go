package viakite

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// serveSessions records a body posted to <errors>/sessions and answers 202.
func (f *fakeErrorsAPI) serveSessions(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	f.mu.Lock()
	f.sessions = append(f.sessions, body)
	f.headers = append(f.headers, r.Header.Clone())
	f.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"accepted":1}`))
}

func (f *fakeErrorsAPI) sessionBodies() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.sessions...)
}

// fakeClock is a time tests move by hand.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (k *fakeClock) now() time.Time {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.t
}

func (k *fakeClock) set(t time.Time) {
	k.mu.Lock()
	k.t = t
	k.mu.Unlock()
}

// sessionsHandler panics on /crash, captures an error on /error (with the
// context) and /error-req (with WithRequest), and answers 200 otherwise.
func sessionsHandler(c *Client) http.Handler {
	return c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/crash":
			panic("boom")
		case "/error":
			c.CaptureError(r.Context(), errors.New("handled"))
		case "/error-req":
			c.CaptureError(context.Background(), errors.New("handled"), WithRequest(r))
		}
		w.WriteHeader(http.StatusOK)
	}))
}

func TestSessionsCountPerMinute(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{Release: "api@1.0.0", Environment: "production"})
	clock := &fakeClock{t: time.Date(2026, 12, 3, 10, 0, 5, 0, time.UTC)}
	c.sessions.now = clock.now
	h := sessionsHandler(c)
	for _, path := range []string{"/", "/", "/error", "/error-req", "/crash"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	_ = c.Flush(context.Background())
	if n := len(api.sessionBodies()); n != 0 {
		t.Fatalf("the minute is not over, yet %d sessions bodies were sent", n)
	}
	clock.set(clock.now().Add(time.Minute))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	_ = c.Flush(context.Background())
	bodies := api.sessionBodies()
	if len(bodies) != 1 {
		t.Fatalf("sent %d sessions bodies, want 1", len(bodies))
	}
	attrs := asMap(t, bodies[0]["attrs"])
	if attrs["release"] != "api@1.0.0" || attrs["environment"] != "production" {
		t.Errorf("attrs = %v", attrs)
	}
	aggs := bodies[0]["aggregates"].([]any)
	got := asMap(t, aggs[0])
	want := map[string]any{"started": "2026-12-03T10:00:00Z", "exited": float64(2), "errored": float64(2),
		"crashed": float64(1), "abnormal": float64(0)}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if len(aggs) != 1 {
		t.Errorf("aggregates = %v", aggs)
	}

	// Shutdown sends the minute that is still running.
	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	bodies = api.sessionBodies()
	if len(bodies) != 2 {
		t.Fatalf("sent %d sessions bodies after Shutdown, want 2", len(bodies))
	}
	last := asMap(t, bodies[1]["aggregates"].([]any)[0])
	if last["started"] != "2026-12-03T10:01:00Z" || last["exited"] != float64(1) {
		t.Errorf("last minute = %v", last)
	}
}

func TestSessionsKeyAndPath(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{PublicKey: "pk_test_us_abc"})
	sessionsHandler(c).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.sessions) != 1 || api.headers[0].Get("Authorization") != "Bearer pk_test_us_abc" {
		t.Fatalf("sessions %v, headers %v", api.sessions, api.headers)
	}
}

func TestSessionsOff(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{DisableSessions: true})
	sessionsHandler(c).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	_ = c.Shutdown(context.Background())
	if n := len(api.sessionBodies()); n != 0 {
		t.Fatalf("sent %d sessions bodies with DisableSessions", n)
	}
	t.Setenv("VIAKITE_PUBLIC_KEY", "")
	bare, err := New(Options{SecretKey: testKey, Project: "prj_1", FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bare.Shutdown(context.Background()) })
	if bare.sessionsOn() {
		t.Fatal("sessions are on without a public key")
	}
}

func TestSessionsRetryFiveHundredsTwice(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	c, err := New(Options{SecretKey: testKey, Project: "prj_1", Endpoint: srv.URL + "/v1/events",
		PublicKey: errorsPublicKey, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	c.sleep = func(context.Context, time.Duration) error { return nil }
	c.Middleware(http.NotFoundHandler()).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if err := c.Shutdown(context.Background()); err == nil || calls.Load() != 3 {
		t.Fatalf("err %v, calls %d, want an error after 3 calls", err, calls.Load())
	}
}
