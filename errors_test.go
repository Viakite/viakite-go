package viakite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeErrorsAPI records every request to /v1/errors and answers each with
// the next status (the last one repeats).
type fakeErrorsAPI struct {
	mu       sync.Mutex
	batches  [][]map[string]any
	headers  []http.Header
	paths    []string
	statuses []int
	sessions []map[string]any // bodies posted to /sessions, kept apart
}

func (f *fakeErrorsAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/sessions") {
		f.serveSessions(w, r)
		return
	}
	var body struct {
		Events []map[string]any `json:"events"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	f.mu.Lock()
	f.batches = append(f.batches, body.Events)
	f.headers = append(f.headers, r.Header.Clone())
	f.paths = append(f.paths, r.URL.Path)
	status := http.StatusAccepted
	if n := len(f.batches); len(f.statuses) > 0 {
		status = f.statuses[min(n-1, len(f.statuses)-1)]
	}
	f.mu.Unlock()
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "30")
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"ids":[]}`))
}

func (f *fakeErrorsAPI) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.batches)
}

func (f *fakeErrorsAPI) events() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []map[string]any
	for _, b := range f.batches {
		out = append(out, b...)
	}
	return out
}

func newErrorsClient(t *testing.T, o Options, statuses ...int) (*Client, *fakeErrorsAPI, *[]time.Duration) {
	t.Helper()
	api := &fakeErrorsAPI{statuses: statuses}
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	o.SecretKey, o.Project, o.Endpoint = testKey, "prj_1", srv.URL+"/v1/events"
	if o.PublicKey == "" {
		o.PublicKey = errorsPublicKey
	}
	o.FlushInterval = -1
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

// asMap reads a JSON object out of a decoded event.
func asMap(t *testing.T, v any) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("not an object: %#v", v)
	}
	return m
}

func TestCaptureErrorPayload(t *testing.T) {
	t.Setenv("VIAKITE_RELEASE", "shop@1.2.3")
	t.Setenv("VIAKITE_ENV", "staging")
	c, api, _ := newErrorsClient(t, Options{PublicKey: "pk_test_us_abc"})
	r := httptest.NewRequest(http.MethodPost, "http://shop.test/cart?coupon=X1", nil)
	r.Header.Set("User-Agent", "Mozilla/5.0")
	r.Header.Set("Cookie", "secret=1")
	id := c.CaptureError(context.Background(), errors.New("cart is empty"),
		WithUser("u_1"), WithTags(map[string]string{"plan": "pro"}), WithExtra(map[string]any{"items": 0}),
		WithFingerprint("{{ default }}", "cart"), WithTrace("t1", "s1"), WithRequest(r))
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(id) {
		t.Fatalf("id = %q", id)
	}
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.paths[0] != "/v1/errors" || api.headers[0].Get("Authorization") != "Bearer pk_test_us_abc" {
		t.Fatalf("path %q, auth %q", api.paths[0], api.headers[0].Get("Authorization"))
	}
	e := api.events()[0]
	want := map[string]any{"event_id": id, "platform": "go", "level": "error", "release": "shop@1.2.3",
		"environment": "staging", "trace_id": "t1", "span_id": "s1"}
	for k, v := range want {
		if e[k] != v {
			t.Errorf("%s = %v, want %v", k, e[k], v)
		}
	}
	if _, err := time.Parse(time.RFC3339Nano, e["timestamp"].(string)); err != nil {
		t.Error(err)
	}
	host, _ := os.Hostname()
	if e["server_name"] != host {
		t.Errorf("server_name = %v", e["server_name"])
	}
	if asMap(t, e["user"])["id"] != "u_1" || asMap(t, e["tags"])["plan"] != "pro" {
		t.Errorf("user %v tags %v", e["user"], e["tags"])
	}
	if asMap(t, e["extra"])["items"] != float64(0) || fmt.Sprint(e["fingerprint"]) != "[{{ default }} cart]" {
		t.Errorf("extra %v fingerprint %v", e["extra"], e["fingerprint"])
	}
	req := asMap(t, e["request"])
	headers := asMap(t, req["headers"])
	if req["method"] != "POST" || req["url"] != "http://shop.test/cart?coupon=X1" ||
		headers["User-Agent"] != "Mozilla/5.0" || len(headers) != 1 {
		t.Errorf("request = %v", req)
	}
	rt := asMap(t, asMap(t, e["contexts"])["runtime"])
	if rt["name"] != "go" || rt["version"] != runtime.Version() {
		t.Errorf("runtime = %v", rt)
	}
	sdk := asMap(t, e["sdk"])
	if sdk["name"] != "viakite.go" || sdk["version"] != Version {
		t.Errorf("sdk = %v", sdk)
	}
}

func TestCaptureNothing(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	if id := c.CaptureError(context.Background(), nil); id != "" {
		t.Fatalf("nil error gave %q", id)
	}
	_ = c.Flush(context.Background())
	if api.count() != 0 {
		t.Fatal("sent a request with nothing to send")
	}
}

func TestCaptureMessage(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	id := c.CaptureMessage(context.Background(), "disk almost full", ErrorLevelWarning)
	_ = c.Flush(context.Background())
	e := api.events()[0]
	if e["event_id"] != id || e["message"] != "disk almost full" || e["level"] != "warning" || e["exception"] != nil {
		t.Fatalf("event = %v", e)
	}
	if api.headers[0].Get("Authorization") != "Bearer "+errorsPublicKey {
		t.Errorf("errors go with the public key, got %q", api.headers[0].Get("Authorization"))
	}
}

// errorsPublicKey is the public key error events are sent with.
const errorsPublicKey = "pk_test_us_errors"

func TestCaptureNeedsAPublicKey(t *testing.T) {
	t.Setenv("VIAKITE_PUBLIC_KEY", "")
	api := &fakeErrorsAPI{}
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	c, err := New(Options{SecretKey: testKey, Project: "prj_1", Endpoint: srv.URL + "/v1/events"})
	if err != nil {
		t.Fatal(err)
	}
	if id := c.CaptureError(context.Background(), errors.New("boom")); id != "" {
		t.Fatalf("captured without a public key: %q", id)
	}
	_ = c.Shutdown(context.Background())
	if api.count() != 0 {
		t.Fatal("sent errors without a public key")
	}
}

// exceptions reads the decoded exception chain of an event.
func exceptions(t *testing.T, e map[string]any) []map[string]any {
	t.Helper()
	list, _ := e["exception"].([]any)
	out := make([]map[string]any, len(list))
	for i, x := range list {
		out[i] = asMap(t, x)
	}
	return out
}

func framesOf(t *testing.T, x map[string]any) []map[string]any {
	t.Helper()
	list, _ := asMap(t, x["stacktrace"])["frames"].([]any)
	out := make([]map[string]any, len(list))
	for i, f := range list {
		out[i] = asMap(t, f)
	}
	return out
}

func TestErrorChain(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	_, cause := os.Open("/does/not/exist")
	err := fmt.Errorf("load config: %w", cause)
	c.CaptureError(context.Background(), err)
	_ = c.Flush(context.Background())
	chain := exceptions(t, api.events()[0])
	if len(chain) != 3 || chain[0]["type"] != "syscall.Errno" {
		t.Fatalf("chain = %v, want the cause (syscall.Errno) first", chain)
	}
	if chain[1]["type"] != "*fs.PathError" || chain[1]["value"] != cause.Error() {
		t.Errorf("middle = %v", chain[1])
	}
	if chain[2]["type"] != "*fmt.wrapError" || chain[2]["value"] != err.Error() {
		t.Errorf("thrown = %v", chain[2])
	}
	m := asMap(t, chain[2]["mechanism"])
	if m["handled"] != true || chain[2]["stacktrace"] == nil || chain[0]["stacktrace"] != nil {
		t.Errorf("the thrown error carries the stack and mechanism: %v", chain)
	}
	var pe *fs.PathError
	if !errors.As(cause, &pe) {
		t.Fatal("expected a *fs.PathError")
	}
}

func TestErrorChainKeepsFive(t *testing.T) {
	err := errors.New("root")
	for i := 0; i < 7; i++ {
		err = fmt.Errorf("level %d: %w", i, err)
	}
	chain := exceptionChain(err, nil, mechanism{})
	if len(chain) != maxChain || chain[maxChain-1].Value != err.Error() {
		t.Fatalf("chain = %+v", chain)
	}
}

func TestFramesAndInApp(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	c.CaptureError(context.Background(), errors.New("boom"))
	_ = c.Flush(context.Background())
	frames := framesOf(t, exceptions(t, api.events()[0])[0])
	last := frames[len(frames)-1]
	if last["function"] != "TestFramesAndInApp" || last["module"] != "github.com/viakite/viakite-go" ||
		last["in_app"] != true || !strings.HasSuffix(last["abs_path"].(string), "errors_test.go") ||
		last["lineno"].(float64) == 0 {
		t.Fatalf("newest frame = %v (the SDK's own frames must be skipped)", last)
	}
	sawStdlib := false
	for _, f := range frames {
		if f["module"] == "testing" {
			sawStdlib = true
			if f["in_app"] != false {
				t.Errorf("standard library frame in app: %v", f)
			}
		}
	}
	if !sawStdlib || frames[0]["module"] != "runtime" {
		t.Errorf("want the oldest call (runtime) first and testing frames: %v", frames)
	}
}

func TestSplitFunction(t *testing.T) {
	cases := map[string][2]string{
		"github.com/acme/shop/cart.(*Cart).Add": {"github.com/acme/shop/cart", "(*Cart).Add"},
		"main.main.func1":                       {"main", "main.func1"},
		"net/http.HandlerFunc.ServeHTTP":        {"net/http", "HandlerFunc.ServeHTTP"},
	}
	for in, want := range cases {
		if m, f := splitFunction(in); m != want[0] || f != want[1] {
			t.Errorf("%s: %q %q", in, m, f)
		}
	}
}

func panicHere() { panic(&os.PathError{Op: "open", Path: "x", Err: fs.ErrNotExist}) }

func TestRecoverCapturesAndPanicsAgain(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	var got any
	func() {
		defer func() { got = recover() }()
		defer c.Recover(context.Background())
		panicHere()
	}()
	if pe, ok := got.(*os.PathError); !ok || pe.Path != "x" {
		t.Fatalf("panicked again with %v", got)
	}
	if api.count() != 1 {
		t.Fatalf("Recover must send at once, sent %d", api.count())
	}
	e := api.events()[0]
	chain := exceptions(t, e)
	thrown := chain[len(chain)-1]
	m := asMap(t, thrown["mechanism"])
	if e["level"] != "fatal" || m["handled"] != false || m["type"] != "panic" || thrown["type"] != "*fs.PathError" {
		t.Fatalf("event = %v", e)
	}
	frames := framesOf(t, thrown)
	if top := frames[len(frames)-1]; top["function"] != "panicHere" {
		t.Errorf("top frame = %v, want the function that panicked", top)
	}
}

func TestRecoverNoPanic(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	func() { defer c.Recover(context.Background()) }()
	if api.count() != 0 {
		t.Fatal("nothing should be sent")
	}
}

func TestMiddleware(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	h := c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic("nil map") }))
	r := httptest.NewRequest(http.MethodGet, "http://shop.test/a?q=1", nil)
	r.Header.Set("User-Agent", "curl/8")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r) // must not panic
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", w.Code)
	}
	_ = c.Flush(context.Background())
	e := api.events()[0]
	thrown := exceptions(t, e)[0]
	req := asMap(t, e["request"])
	if thrown["type"] != "panic" || thrown["value"] != "nil map" || asMap(t, thrown["mechanism"])["handled"] != false {
		t.Errorf("exception = %v", thrown)
	}
	if req["method"] != "GET" || req["url"] != "http://shop.test/a?q=1" || asMap(t, req["headers"])["User-Agent"] != "curl/8" {
		t.Errorf("request = %v", req)
	}
}

func TestMiddlewareKeepsWrittenStatus(t *testing.T) {
	c, _, _ := newErrorsClient(t, Options{})
	h := c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		panic("late")
	}))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusTeapot {
		t.Fatalf("status = %d", w.Code)
	}
}

func TestMiddlewarePassesAbortHandler(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	h := c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) }))
	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	_ = c.Flush(context.Background())
	if got != http.ErrAbortHandler || api.count() != 0 {
		t.Fatalf("got %v, sent %d", got, api.count())
	}
}

func TestSpikeLimitPausesWithoutRetry(t *testing.T) {
	c, api, waits := newErrorsClient(t, Options{}, http.StatusTooManyRequests, http.StatusAccepted)
	c.CaptureError(context.Background(), errors.New("one"))
	err := c.Flush(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusTooManyRequests {
		t.Fatalf("Flush = %v", err)
	}
	if api.count() != 1 || len(*waits) != 0 {
		t.Fatalf("429 was retried: %d requests, waits %v", api.count(), *waits)
	}
	if id := c.CaptureError(context.Background(), errors.New("two")); id != "" {
		t.Fatalf("captured during the pause: %q", id)
	}
	_ = c.Flush(context.Background())
	if api.count() != 1 {
		t.Fatalf("sent during the pause: %d", api.count())
	}
	c.errs.mu.Lock()
	until := c.errs.pausedUntil
	c.errs.mu.Unlock()
	if d := time.Until(until); d < 25*time.Second || d > 31*time.Second {
		t.Errorf("paused for %v, want Retry-After's 30 s", d)
	}
}

func TestErrorsRetryOn5xx(t *testing.T) {
	c, api, waits := newErrorsClient(t, Options{}, http.StatusBadGateway, http.StatusAccepted)
	c.CaptureError(context.Background(), errors.New("one"))
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.count() != 2 || len(*waits) != 1 {
		t.Fatalf("requests %d, waits %v", api.count(), *waits)
	}
	b := api.batches
	if b[0][0]["event_id"] != b[1][0]["event_id"] {
		t.Error("a retry must keep the event id")
	}
}

func TestErrorsBatchesOf100(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{MaxQueueSize: 500})
	c.opts.FlushAt = 1000 // keep the background sender asleep
	for i := 0; i < 250; i++ {
		c.CaptureMessage(context.Background(), fmt.Sprint("m", i), ErrorLevelInfo)
	}
	_ = c.Flush(context.Background())
	if api.count() != 3 || len(api.batches[0]) != 100 || len(api.batches[2]) != 50 {
		t.Fatalf("batches = %d, first %d", api.count(), len(api.batches[0]))
	}
}

func TestShutdownFlushesErrors(t *testing.T) {
	c, api, _ := newErrorsClient(t, Options{})
	c.CaptureError(context.Background(), errors.New("last words"))
	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.count() != 1 {
		t.Fatalf("sent %d", api.count())
	}
	if id := c.CaptureError(context.Background(), errors.New("after")); id != "" {
		t.Fatalf("captured after Shutdown: %q", id)
	}
}

func TestErrorsEndpointDefault(t *testing.T) {
	o, err := Options{SecretKey: testKey, Project: "prj_1"}.resolve()
	if err != nil {
		t.Fatal(err)
	}
	if want := "https://us.e." + Domain + "/v1/errors"; o.ErrorsEndpoint != want {
		t.Fatalf("ErrorsEndpoint = %q, want %q", o.ErrorsEndpoint, want)
	}
}
