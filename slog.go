package logman

import (
	"context"
	"log/slog"
	"slices"
	"time"
)

// The slog levels of the RFC 5424 levels slog has no name for. Records at or above one
// are sent at that level: slog.LevelWarn+2 is still Warning, LevelCritical is Critical.
const (
	LevelNotice    = slog.LevelInfo + 2
	LevelCritical  = slog.LevelError + 4
	LevelAlert     = slog.LevelError + 8
	LevelEmergency = slog.LevelError + 12
)

// FromSlog is the level a slog record is sent at.
func FromSlog(l slog.Level) Level {
	switch {
	case l >= LevelEmergency:
		return Emergency
	case l >= LevelAlert:
		return Alert
	case l >= LevelCritical:
		return Critical
	case l >= slog.LevelError:
		return Error
	case l >= slog.LevelWarn:
		return Warning
	case l >= LevelNotice:
		return Notice
	case l >= slog.LevelInfo:
		return Info
	default:
		return Debug
	}
}

type traceKey struct{}

// ContextWithTrace makes the records logged through a Handler with ctx (slog's
// InfoContext and the like) have this trace, e.g. in an HTTP middleware.
func ContextWithTrace(ctx context.Context, trace string) context.Context {
	return context.WithValue(ctx, traceKey{}, trace)
}

// TraceFromContext is the trace ContextWithTrace put in ctx; "" when there is none.
func TraceFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	t, _ := ctx.Value(traceKey{}).(string)
	return t
}

// HandlerOptions configure a Handler.
type HandlerOptions struct {
	// The least severe level sent (default slog.LevelInfo, as in slog's own handlers).
	Level slog.Leveler
}

// A Handler is a slog.Handler that sends records through a Logger: the message as it is
// (no {placeholders}), the attributes as the context (groups as nested objects), and the
// trace of the record's context (ContextWithTrace), else the Logger's.
//
//	slog.SetDefault(slog.New(logman.NewHandler(logger, nil)))
type Handler struct {
	logger *Logger
	level  slog.Leveler
	// What WithGroup and WithAttrs added, in order.
	steps []step
}

type step struct {
	group string
	attrs []slog.Attr
}

// NewHandler makes a Handler for logger; opts may be nil.
func NewHandler(logger *Logger, opts *HandlerOptions) *Handler {
	h := &Handler{logger: logger, level: slog.LevelInfo}
	if opts != nil && opts.Level != nil {
		h.level = opts.Level
	}
	return h
}

func (h *Handler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	root := map[string]any{}
	current := root
	var path []string
	// Groups only appear once something is in them.
	into := func() map[string]any {
		if current == nil {
			current = root
			for _, g := range path {
				sub, ok := current[g].(map[string]any)
				if !ok {
					sub = map[string]any{}
					current[g] = sub
				}
				current = sub
			}
		}
		return current
	}
	for _, s := range h.steps {
		if s.group != "" {
			path = append(path, s.group)
			current = nil
			continue
		}
		addAttrs(into(), s.attrs, len(path))
	}
	if r.NumAttrs() > 0 {
		attrs := make([]slog.Attr, 0, r.NumAttrs())
		r.Attrs(func(a slog.Attr) bool {
			attrs = append(attrs, a)
			return true
		})
		addAttrs(into(), attrs, len(path))
	}

	trace := TraceFromContext(ctx)
	if trace == "" {
		trace = h.logger.Trace()
	}
	at := r.Time
	if at.IsZero() {
		at = time.Now()
	}
	h.logger.add(FromSlog(r.Level), at, r.Message, root, trace)
	return nil
}

func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	return h.with(step{attrs: slices.Clone(attrs)})
}

func (h *Handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return h.with(step{group: name})
}

func (h *Handler) with(s step) *Handler {
	return &Handler{logger: h.logger, level: h.level, steps: append(slices.Clone(h.steps), s)}
}
