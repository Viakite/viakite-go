package viakite

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestSlogLevels(t *testing.T) {
	cases := []struct {
		in   slog.Level
		want LogLevel
	}{
		{slog.LevelDebug - 4, LevelTrace},
		{slog.LevelDebug, LevelDebug},
		{slog.LevelInfo, LevelInfo},
		{slog.LevelInfo + 2, LevelInfo},
		{slog.LevelWarn, LevelWarn},
		{slog.LevelError, LevelError},
		{slog.LevelError + 4, LevelFatal},
	}
	for _, c := range cases {
		if got := levelFromSlog(c.in); got != c.want {
			t.Errorf("levelFromSlog(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestSlogHandlerGroupsAndAttrs(t *testing.T) {
	h := newTestLogs(t, nil)
	logger := slog.New(h.logs.With("app", "shop").Handler(nil)).
		With("request_id", "r1").
		WithGroup("req").
		With("method", "GET")
	logger.Info("served",
		"status", 200,
		slog.Group("user", "id", "u1", "plan", "pro"),
		slog.Group("", "inlined", true),
		slog.Group("empty"),
		"took", 1500*time.Millisecond,
		"err", errors.New("late"),
		"trace_id", "nested-not-trace")
	_ = h.logs.Flush(context.Background())
	lines := h.api.lines()
	if len(lines) != 1 {
		t.Fatalf("got %d lines", len(lines))
	}
	l := lines[0]
	if l["level"] != "info" || l["message"] != "served" || l["source"] != "go" || l["trace_id"] != nil {
		t.Errorf("line = %v", l)
	}
	want := map[string]any{
		"app": "shop", "request_id": "r1", "req.method": "GET", "req.status": float64(200),
		"req.user.id": "u1", "req.user.plan": "pro", "req.inlined": true,
		"req.took": float64(1500 * time.Millisecond), "req.err": "late",
		"req.trace_id": "nested-not-trace",
	}
	attrs := l["attributes"].(map[string]any)
	for k, v := range want {
		if attrs[k] != v {
			t.Errorf("%s = %v, want %v", k, attrs[k], v)
		}
	}
	if len(attrs) != len(want) {
		t.Errorf("attributes = %v", attrs)
	}
}

func TestSlogHandlerLevelsAndMin(t *testing.T) {
	h := newTestLogs(t, nil, WithMinLevel(LevelDebug))
	logger := slog.New(h.logs.Handler(&slog.HandlerOptions{Level: slog.LevelDebug - 8}))
	ctx := context.Background()
	logger.Log(ctx, slog.LevelDebug-4, "trace dropped by WithMinLevel")
	logger.Debug("d")
	logger.Warn("w")
	logger.Error("e")
	logger.Log(ctx, slog.LevelError+4, "f")
	quiet := slog.New(h.logs.Handler(&slog.HandlerOptions{Level: slog.LevelWarn}))
	quiet.Info("dropped by Level")
	quiet.Warn("w2")
	_ = h.logs.Flush(ctx)
	var got []string
	for _, l := range h.api.lines() {
		got = append(got, l["level"].(string)+":"+l["message"].(string))
	}
	if s := strings.Join(got, ","); s != "debug:d,warn:w,error:e,fatal:f,warn:w2" {
		t.Errorf("lines = %s", s)
	}
}

func TestSlogHandlerSourceAndTrace(t *testing.T) {
	h := newTestLogs(t, nil, WithTraceContext(func(ctx context.Context) (string, string) {
		id, _ := ctx.Value(traceKey{}).(string)
		return id, ""
	}))
	logger := slog.New(h.logs.Handler(&slog.HandlerOptions{
		AddSource: true,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == "password" {
				return slog.String(a.Key, "***")
			}
			return a
		},
	}))
	ctx := context.WithValue(context.Background(), traceKey{}, "abc")
	logger.InfoContext(ctx, "with source", "password", "hunter2")
	_ = h.logs.Flush(context.Background())
	l := h.api.lines()[0]
	attrs := l["attributes"].(map[string]any)
	if !strings.HasSuffix(attrs["code.filepath"].(string), "logs_slog_test.go") ||
		attrs["code.lineno"].(float64) <= 0 ||
		!strings.HasSuffix(attrs["code.function"].(string), "TestSlogHandlerSourceAndTrace") {
		t.Errorf("source = %v", attrs)
	}
	if attrs["password"] != "***" {
		t.Errorf("ReplaceAttr not applied: %v", attrs["password"])
	}
	if l["trace_id"] != "abc" {
		t.Errorf("trace_id = %v", l["trace_id"])
	}
}

type traceKey struct{}

func TestSlogArgsToAttrs(t *testing.T) {
	attrs := argsToAttrs([]any{"a", 1, slog.Bool("b", true), 3, "dangling"})
	var keys []string
	for _, a := range attrs {
		keys = append(keys, a.Key)
	}
	if s := strings.Join(keys, ","); s != "a,b,"+badKey+","+badKey {
		t.Errorf("keys = %s", s)
	}
}
