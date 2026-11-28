package viakite

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestLogsKeyShape(t *testing.T) {
	for _, key := range []string{"", "sk_test_eu_abcdefghijklmnopqrstuvwxyz234567",
		"pk_prod_eu_abcdefghijklmnopqrstuvwxyz234567", "pk_test_eur_abcdefghijklmnopqrstuvwxyz23456",
		"pk_test_eu_short", "pk_test_eu_abc_defghijklmnopqrstuvwxyz234567"} {
		if _, err := NewLogs(key); err == nil {
			t.Errorf("NewLogs(%q) took a bad key", key)
		}
	}
}

func TestLogsEndpointFromRegion(t *testing.T) {
	cfg, err := resolveLogsConfig(" "+testPublicKey+" ", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "https://eu.e." + Domain + "/v1/logs"; cfg.endpoint != want {
		t.Errorf("endpoint = %q, want %q", cfg.endpoint, want)
	}
	if cfg.flushAt != 100 || cfg.interval != 2*time.Second || cfg.maxQueue != 10000 {
		t.Errorf("defaults = %d %v %d", cfg.flushAt, cfg.interval, cfg.maxQueue)
	}
	cfg, _ = resolveLogsConfig(testPublicKey, []LogsOption{WithFlushAt(5000)})
	if cfg.flushAt != 1000 {
		t.Errorf("flushAt = %d, want the cap 1000", cfg.flushAt)
	}
}

func TestLogsEnvFallbacks(t *testing.T) {
	for _, k := range []string{"VIAKITE_SERVICE", "OTEL_SERVICE_NAME", "VIAKITE_ENVIRONMENT",
		"VIAKITE_RELEASE", "GITHUB_SHA", "RENDER_GIT_COMMIT", "HEROKU_SLUG_COMMIT"} {
		t.Setenv(k, "")
	}
	cfg, _ := resolveLogsConfig(testPublicKey, nil)
	if cfg.service == "" || cfg.environment != "" || cfg.release != "" || cfg.host == "" {
		t.Errorf("guesses = %+v", cfg)
	}
	t.Setenv("OTEL_SERVICE_NAME", "otel-svc")
	t.Setenv("RENDER_GIT_COMMIT", "abc123")
	t.Setenv("VIAKITE_ENVIRONMENT", "staging")
	cfg, _ = resolveLogsConfig(testPublicKey, nil)
	if cfg.service != "otel-svc" || cfg.release != "abc123" || cfg.environment != "staging" {
		t.Errorf("from env = %q %q %q", cfg.service, cfg.release, cfg.environment)
	}
	t.Setenv("VIAKITE_SERVICE", "vk-svc")
	t.Setenv("GITHUB_SHA", "def456")
	cfg, _ = resolveLogsConfig(testPublicKey, nil)
	if cfg.service != "vk-svc" || cfg.release != "def456" {
		t.Errorf("precedence = %q %q", cfg.service, cfg.release)
	}
	cfg, _ = resolveLogsConfig(testPublicKey, []LogsOption{WithService("opt"), WithRelease("v1"), WithHost("h1")})
	if cfg.service != "opt" || cfg.release != "v1" || cfg.host != "h1" {
		t.Errorf("options = %q %q %q", cfg.service, cfg.release, cfg.host)
	}
}

func TestLogsBodyShapeAndAuth(t *testing.T) {
	h := newTestLogs(t, nil, WithEnvironment("production"), WithRelease("v2"), WithHost("box"),
		WithTraceContext(func(context.Context) (string, string) { return "t-ctx", "s-ctx" }))
	h.logs.Info(context.Background(), "order paid", "order", 42, "user.plan", "pro", "bad")
	h.logs.Warn(context.Background(), "slow", "trace_id", "t-attr", "span_id", "s-attr")
	if err := h.logs.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	lines := h.api.lines()
	if len(lines) != 2 {
		t.Fatalf("got %d lines", len(lines))
	}
	l := lines[0]
	if _, err := time.Parse(time.RFC3339Nano, l["timestamp"].(string)); err != nil {
		t.Errorf("timestamp: %v", err)
	}
	want := map[string]any{"level": "info", "message": "order paid", "service": "api",
		"environment": "production", "release": "v2", "host": "box", "source": "go",
		"trace_id": "t-ctx", "span_id": "s-ctx"}
	for k, v := range want {
		if l[k] != v {
			t.Errorf("%s = %v, want %v", k, l[k], v)
		}
	}
	attrs := l["attributes"].(map[string]any)
	if attrs["order"] != float64(42) || attrs["user.plan"] != "pro" || attrs[badKey] != "bad" {
		t.Errorf("attributes = %v", attrs)
	}
	if lines[1]["trace_id"] != "t-attr" || lines[1]["span_id"] != "s-attr" || lines[1]["attributes"] != nil {
		t.Errorf("trace from attrs = %v", lines[1])
	}
	_, headers, _ := h.api.snapshot()
	hd := headers[0]
	if hd.Get("Authorization") != "Bearer "+testPublicKey || hd.Get("Content-Type") != "application/json" ||
		hd.Get("Content-Encoding") != "" {
		t.Errorf("headers = %v", hd)
	}
}

func TestLogsOmitsEmptyFields(t *testing.T) {
	h := newTestLogs(t, nil)
	h.logs.core.cfg.service, h.logs.core.cfg.host = "", ""
	h.logs.Info(context.Background(), "")
	_ = h.logs.Flush(context.Background())
	l := h.api.lines()[0]
	for _, k := range []string{"message", "service", "host", "environment", "trace_id", "attributes"} {
		if _, ok := l[k]; ok {
			t.Errorf("%s sent though empty", k)
		}
	}
}

func TestLogsMinLevel(t *testing.T) {
	h := newTestLogs(t, nil, WithMinLevel(LevelWarn))
	ctx := context.Background()
	h.logs.Trace(ctx, "t")
	h.logs.Debug(ctx, "d")
	h.logs.Info(ctx, "i")
	h.logs.Warn(ctx, "w")
	h.logs.Error(ctx, "e")
	h.logs.Fatal(ctx, "f")
	_ = h.logs.Flush(ctx)
	var got []string
	for _, l := range h.api.lines() {
		got = append(got, l["level"].(string))
	}
	if strings.Join(got, ",") != "warn,error,fatal" {
		t.Errorf("levels = %v", got)
	}
}

func TestLogsWith(t *testing.T) {
	h := newTestLogs(t, nil)
	child := h.logs.With("request_id", "r1", "user.id", "u1")
	child.With("step", 2).Info(context.Background(), "nested", "user.id", "u2")
	h.logs.Info(context.Background(), "parent")
	_ = child.Flush(context.Background())
	lines := h.api.lines()
	a := lines[0]["attributes"].(map[string]any)
	if a["request_id"] != "r1" || a["user.id"] != "u2" || a["step"] != float64(2) {
		t.Errorf("child attributes = %v", a)
	}
	if lines[1]["attributes"] != nil {
		t.Errorf("parent got the child's attributes: %v", lines[1]["attributes"])
	}
}

func TestLogsQueueCap(t *testing.T) {
	h := newTestLogs(t, nil, WithMaxQueue(3))
	for _, m := range []string{"a", "b", "c", "d", "e"} {
		h.logs.Info(context.Background(), m)
	}
	if h.logs.Dropped() != 2 {
		t.Errorf("dropped = %d", h.logs.Dropped())
	}
	_ = h.logs.Flush(context.Background())
	var got []string
	for _, l := range h.api.lines() {
		got = append(got, l["message"].(string))
	}
	if strings.Join(got, "") != "cde" {
		t.Errorf("kept %v, want the newest", got)
	}
	if errs := h.errors(); len(errs) != 1 || !strings.Contains(errs[0].Error(), "2 log line(s) dropped") {
		t.Errorf("errors = %v", errs)
	}
}

func TestLogsCloseFlushes(t *testing.T) {
	h := newTestLogs(t, nil)
	h.logs.Info(context.Background(), "last words")
	if err := h.logs.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.logs.Info(context.Background(), "after close")
	if err := h.logs.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if lines := h.api.lines(); len(lines) != 1 || lines[0]["message"] != "last words" {
		t.Errorf("lines = %v", lines)
	}
}

func TestLogsIntervalFlushAndNoPanic(t *testing.T) {
	h := newTestLogs(t, nil, WithFlushInterval(20*time.Millisecond))
	var nilLogs *Logs
	nilLogs.Info(context.Background(), "ignored")
	h.logs.Info(context.Background(), "odd values", "ch", make(chan int), "err", errors.New("bad"),
		"panics", panicky{})
	h.logs.Info(context.Background(), "tick")
	deadline := time.Now().Add(5 * time.Second)
	for h.api.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	lines := h.api.lines()
	if len(lines) != 1 || lines[0]["message"] != "tick" {
		t.Fatalf("lines = %v", lines)
	}
	if errs := h.errors(); len(errs) != 1 || !strings.Contains(errs[0].Error(), "dropped") {
		t.Errorf("errors = %v", errs)
	}
}

// panicky panics when encoded, as a broken MarshalJSON might.
type panicky struct{}

func (panicky) MarshalJSON() ([]byte, error) { panic("broken") }
