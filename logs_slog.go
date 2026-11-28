package viakite

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"time"
)

// field is one attribute with its dotted key, ready to send.
type field struct {
	key   string
	value any
}

// badKey is the key slog gives a value with no key before it.
const badKey = "!BADKEY"

// argsToAttrs reads log call arguments as log/slog does: slog.Attr values,
// or a string key followed by its value. A value with no key gets "!BADKEY".
func argsToAttrs(args []any) []slog.Attr {
	var attrs []slog.Attr
	for len(args) > 0 {
		switch a := args[0].(type) {
		case slog.Attr:
			attrs = append(attrs, a)
			args = args[1:]
		case string:
			if len(args) == 1 {
				attrs = append(attrs, slog.String(badKey, a))
				return attrs
			}
			attrs = append(attrs, slog.Any(a, args[1]))
			args = args[2:]
		default:
			attrs = append(attrs, slog.Any(badKey, a))
			args = args[1:]
		}
	}
	return attrs
}

// flattenAttrs appends attrs to out with prefix before their keys. Groups
// become dotted keys (req.method); a group with no key is inlined, an empty
// group and an attribute with no key are dropped, as slog does.
func flattenAttrs(out []field, prefix string, attrs []slog.Attr) []field {
	for _, a := range attrs {
		v := a.Value.Resolve()
		if v.Kind() == slog.KindGroup {
			inner := prefix
			if a.Key != "" {
				inner = prefix + a.Key + "."
			}
			out = flattenAttrs(out, inner, v.Group())
			continue
		}
		if a.Key == "" {
			continue
		}
		out = append(out, field{key: prefix + a.Key, value: jsonValue(v)})
	}
	return out
}

// jsonValue turns a slog value into something encoding/json writes well:
// times as RFC 3339, durations as nanoseconds (like slog's JSON handler),
// errors as their text, and anything that can't be encoded as its %+v text.
func jsonValue(v slog.Value) any {
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		return v.Uint64()
	case slog.KindFloat64:
		f := v.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprint(f)
		}
		return f
	case slog.KindBool:
		return v.Bool()
	case slog.KindDuration:
		return v.Duration().Nanoseconds()
	case slog.KindTime:
		return v.Time().Format(time.RFC3339Nano)
	}
	a := v.Any()
	if err, ok := a.(error); ok {
		if _, marshals := a.(json.Marshaler); !marshals {
			return err.Error()
		}
	}
	if _, err := json.Marshal(a); err != nil {
		return fmt.Sprintf("%+v", a)
	}
	return a
}

// fieldsToMap builds a line's attributes; a later key wins over an earlier
// one. The top-level keys trace_id and span_id fill the line's trace
// fields instead.
func fieldsToMap(fields []field, line *logLine) map[string]any {
	if len(fields) == 0 {
		return nil
	}
	m := make(map[string]any, len(fields))
	for _, f := range fields {
		if s, ok := f.value.(string); ok && s != "" {
			switch f.key {
			case "trace_id":
				line.TraceID = s
				continue
			case "span_id":
				line.SpanID = s
				continue
			}
		}
		m[f.key] = f.value
	}
	if len(m) == 0 {
		return nil
	}
	return m
}

// levelFromSlog maps a slog level to a Viakite level: below Debug is trace,
// above Error is fatal, and the levels between round down.
func levelFromSlog(l slog.Level) LogLevel {
	switch {
	case l < slog.LevelDebug:
		return LevelTrace
	case l < slog.LevelInfo:
		return LevelDebug
	case l < slog.LevelWarn:
		return LevelInfo
	case l < slog.LevelError:
		return LevelWarn
	case l == slog.LevelError:
		return LevelError
	}
	return LevelFatal
}

// Handler answers a log/slog handler that sends every record as a line, so
// slog.New(logs.Handler(nil)) logs to Viakite. opts may be nil; its Level
// sets the lowest slog level kept (on top of WithMinLevel), AddSource adds
// code.filepath, code.lineno and code.function, and ReplaceAttr is applied
// to every attribute that is not a group.
func (l *Logs) Handler(opts *slog.HandlerOptions) slog.Handler {
	if opts == nil {
		opts = &slog.HandlerOptions{}
	}
	return &logsHandler{logs: l, opts: *opts}
}

// logsHandler is the slog.Handler of a Logs.
type logsHandler struct {
	logs   *Logs
	opts   slog.HandlerOptions
	groups []string // open groups, outermost first
	prefix string   // the open groups as a key prefix, "req."
	fields []field  // from WithAttrs, already flattened
}

// Enabled reports whether a record at this level would be sent.
func (h *logsHandler) Enabled(_ context.Context, level slog.Level) bool {
	if h.opts.Level != nil && level < h.opts.Level.Level() {
		return false
	}
	return levelFromSlog(level) >= h.logs.core.cfg.minLevel
}

// Handle queues the record as a line.
func (h *logsHandler) Handle(ctx context.Context, r slog.Record) error {
	if !h.Enabled(ctx, r.Level) {
		return nil
	}
	defer h.logs.core.recoverLine()
	fields := flattenAttrs(nil, "", h.logs.attrs)
	fields = append(fields, h.fields...)
	if h.opts.AddSource && r.PC != 0 {
		frame, _ := runtime.CallersFrames([]uintptr{r.PC}).Next()
		fields = append(fields, field{"code.filepath", frame.File},
			field{"code.lineno", frame.Line}, field{"code.function", frame.Function})
	}
	var attrs []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		return true
	})
	fields = flattenAttrs(fields, h.prefix, h.replace(attrs))
	at := r.Time
	if at.IsZero() {
		at = time.Now()
	}
	h.logs.core.enqueue(ctx, at, levelFromSlog(r.Level), r.Message, fields)
	return nil
}

// WithAttrs answers a handler that adds attrs, inside the open groups, to
// every record.
func (h *logsHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	next := *h
	next.fields = flattenAttrs(append([]field(nil), h.fields...), h.prefix, h.replace(attrs))
	return &next
}

// WithGroup answers a handler whose later attributes sit inside the group
// name, as dotted keys.
func (h *logsHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	next.groups = append(append([]string(nil), h.groups...), name)
	next.prefix = h.prefix + name + "."
	return &next
}

// replace applies ReplaceAttr, when set, to attrs that are not groups.
func (h *logsHandler) replace(attrs []slog.Attr) []slog.Attr {
	if h.opts.ReplaceAttr == nil {
		return attrs
	}
	out := make([]slog.Attr, 0, len(attrs))
	for _, a := range attrs {
		if a.Value.Kind() != slog.KindGroup {
			a = h.opts.ReplaceAttr(h.groups, a)
		}
		out = append(out, a)
	}
	return out
}
