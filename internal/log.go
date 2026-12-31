package internal

import (
	"io"
	"log/slog"
	"os"
	"path"
	"runtime/debug"
	"strings"
	"time"

	"github.com/lmittmann/tint"
	"github.com/mattn/go-isatty"
)

var modulePrefix string
var moduleLastSegment string

func init() {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Path != "" {
		modulePrefix = info.Main.Path + "/"
		moduleLastSegment = path.Base(info.Main.Path)
	}
}

const LevelTrace = slog.LevelDebug - 4

// LoggingConfig configures logging.
type LoggingConfig struct {
	Level  string `yaml:"level"`
	Type   string `yaml:"type"`
	Stderr bool   `yaml:"stderr"`
	Source bool   `yaml:"source"`
}

// ParseLevel returns the slog level for a logging.level value, or for the
// LOG_LEVEL environment variable when it is set. Unknown values mean info.
func ParseLevel(level string) slog.Level {
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		level = v
	}

	switch strings.ToUpper(level) {
	case "TRACE":
		return LevelTrace
	case "DEBUG":
		return slog.LevelDebug
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// NewLogHandler constructs a slog.Handler for w using the given level, format
// type ("text", "json", or "pretty"), and source flag.
func NewLogHandler(w io.Writer, level, typ string, addSource bool) slog.Handler {
	logOptions := slog.HandlerOptions{
		Level:       ParseLevel(level),
		AddSource:   addSource,
		ReplaceAttr: ReplaceAttr,
	}

	switch strings.ToLower(strings.TrimSpace(typ)) {
	case "json":
		return slog.NewJSONHandler(w, &logOptions)
	case "pretty":
		noColor := true
		if f, ok := w.(*os.File); ok {
			noColor = !isatty.IsTerminal(f.Fd()) && !isatty.IsCygwinTerminal(f.Fd())
		}
		return tint.NewHandler(w, &tint.Options{
			Level:       logOptions.Level,
			AddSource:   addSource,
			TimeFormat:  time.TimeOnly,
			NoColor:     noColor,
			ReplaceAttr: ReplaceAttr,
		})
	default:
		return slog.NewTextHandler(w, &logOptions)
	}
}

func InitLog(w io.Writer, level, typ string, addSource bool) {
	// Set global default logger.
	slog.SetDefault(slog.New(NewLogHandler(w, level, typ, addSource)))
}

func CleanSourcePath(src *slog.Source) {
	if modulePrefix == "" {
		return
	}

	if idx := strings.Index(src.File, modulePrefix); idx >= 0 {
		src.File = src.File[idx+len(modulePrefix):]
		return
	}

	moduleName := strings.TrimSuffix(modulePrefix, "/")
	if idx := strings.Index(src.File, moduleName+"@"); idx >= 0 {
		rest := src.File[idx+len(moduleName):]
		if _, after, ok := strings.Cut(rest, "/"); ok {
			src.File = after
		}
		return
	}

	if moduleLastSegment != "" {
		sep := "/" + moduleLastSegment + "/"
		if idx := strings.LastIndex(src.File, sep); idx >= 0 {
			src.File = src.File[idx+len(sep):]
		}
	}
}

func ReplaceAttr(groups []string, a slog.Attr) slog.Attr {
	if a.Key == slog.LevelKey && a.Value.Any() == LevelTrace {
		a.Value = slog.StringValue("TRACE")
	}

	if a.Key == slog.SourceKey {
		if src, ok := a.Value.Any().(*slog.Source); ok {
			CleanSourcePath(src)
		}
	}

	return a
}
