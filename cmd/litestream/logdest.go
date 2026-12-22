package main

import (
	"context"
	"log/slog"

	"github.com/benbjohnson/litestream/internal"
)

// newServiceLogHandler is set while running as a Windows service. There stdout
// and stderr lead nowhere, so once the config is read the log goes to the
// handler it returns (the Windows Event Log) in place of the console.
var newServiceLogHandler func(level slog.Leveler) slog.Handler

// applyServiceLog points the default logger back at the service's log after
// InitLog has pointed it at the console. It does nothing outside a service.
func applyServiceLog(cfg internal.LoggingConfig) {
	if newServiceLogHandler == nil {
		return
	}
	slog.SetDefault(slog.New(newServiceLogHandler(internal.ParseLevel(cfg.Level))))
}

// levelRouter sends each record to one of three handlers by its level, so a
// destination such as the Event Log can file warnings and errors as such.
type levelRouter struct {
	info, warn, error slog.Handler
}

func (h levelRouter) pick(l slog.Level) slog.Handler {
	switch {
	case l >= slog.LevelError:
		return h.error
	case l >= slog.LevelWarn:
		return h.warn
	default:
		return h.info
	}
}

func (h levelRouter) Enabled(ctx context.Context, l slog.Level) bool {
	return h.pick(l).Enabled(ctx, l)
}

func (h levelRouter) Handle(ctx context.Context, r slog.Record) error {
	return h.pick(r.Level).Handle(ctx, r)
}

func (h levelRouter) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelRouter{h.info.WithAttrs(attrs), h.warn.WithAttrs(attrs), h.error.WithAttrs(attrs)}
}

func (h levelRouter) WithGroup(name string) slog.Handler {
	return levelRouter{h.info.WithGroup(name), h.warn.WithGroup(name), h.error.WithGroup(name)}
}
