package internal_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream/internal"
)

func TestInitLog_PrettyHandler(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "pretty", false)
	slog.Default().Info("test message")

	output := buf.String()
	if strings.Contains(output, "\x1b[") {
		t.Fatalf("expected no ANSI codes for non-TTY writer, got: %q", output)
	}
}

func TestInitLog_TextHandler(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "text", false)
	slog.Default().Info("test message")
}

func TestInitLog_JSONHandler(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "json", false)
	slog.Default().Info("test message")
}

func TestInitLog_CaseInsensitiveAndTrimmedTypes(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")
	orig := slog.Default()
	t.Cleanup(func() { slog.SetDefault(orig) })

	tests := []struct {
		name  string
		typ   string
		check func(t *testing.T, out string)
	}{
		{
			name: "uppercase JSON",
			typ:  "JSON",
			check: func(t *testing.T, out string) {
				var record map[string]any
				if err := json.Unmarshal([]byte(out), &record); err != nil {
					t.Fatalf("expected valid JSON log output, got %q: %v", out, err)
				}
				if record["msg"] != "test message" {
					t.Fatalf("expected msg=%q, got %v", "test message", record["msg"])
				}
			},
		},
		{
			name: "mixed-case trimmed JSON",
			typ:  "  Json  ",
			check: func(t *testing.T, out string) {
				var record map[string]any
				if err := json.Unmarshal([]byte(out), &record); err != nil {
					t.Fatalf("expected valid JSON log output, got %q: %v", out, err)
				}
			},
		},
		{
			name: "mixed-case Text",
			typ:  "Text",
			check: func(t *testing.T, out string) {
				if !strings.Contains(out, `msg="test message"`) {
					t.Fatalf("expected text log output, got %q", out)
				}
			},
		},
		{
			name: "empty defaults to text",
			typ:  "",
			check: func(t *testing.T, out string) {
				if !strings.Contains(out, `msg="test message"`) {
					t.Fatalf("expected text log output, got %q", out)
				}
			},
		},
		{
			name: "whitespace defaults to text",
			typ:  "   ",
			check: func(t *testing.T, out string) {
				if !strings.Contains(out, `msg="test message"`) {
					t.Fatalf("expected text log output, got %q", out)
				}
			},
		},
		{
			name: "mixed-case Pretty",
			typ:  "Pretty",
			check: func(t *testing.T, out string) {
				if !strings.Contains(out, "INF test message") {
					t.Fatalf("expected pretty log output, got %q", out)
				}
			},
		},
		{
			name: "uppercase trimmed Pretty",
			typ:  "  PRETTY  ",
			check: func(t *testing.T, out string) {
				if !strings.Contains(out, "INF test message") {
					t.Fatalf("expected pretty log output, got %q", out)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			internal.InitLog(&buf, "INFO", tt.typ, false)
			slog.Default().Info("test message")
			tt.check(t, buf.String())
		})
	}
}

func TestInitLog_InvalidTypeFallsBackToText(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")
	orig := slog.Default()
	t.Cleanup(func() { slog.SetDefault(orig) })

	for _, typ := range []string{"yaml", "unknown", "jsn"} {
		t.Run(typ, func(t *testing.T) {
			var buf bytes.Buffer
			internal.InitLog(&buf, "INFO", typ, false)
			slog.Default().Info("fallback message")

			out := buf.String()
			if !strings.Contains(out, `msg="fallback message"`) {
				t.Fatalf("expected text fallback output for %q, got %q", typ, out)
			}
		})
	}
}

func TestInitLog_AddSource(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "text", true)
	slog.Default().Info("test message")

	output := buf.String()
	if !strings.Contains(output, "source=") {
		t.Fatalf("expected source= in output, got: %s", output)
	}
}

func TestInitLog_PrettyAddSource(t *testing.T) {
	var buf bytes.Buffer
	internal.InitLog(&buf, "INFO", "pretty", true)
	slog.Default().Info("test message")

	output := buf.String()
	if !strings.Contains(output, "log_test.go") {
		t.Fatalf("expected source file in output, got: %s", output)
	}
}

func TestInitLog_AllLevels(t *testing.T) {
	for _, level := range []string{"TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR"} {
		t.Run(level, func(t *testing.T) {
			var buf bytes.Buffer
			internal.InitLog(&buf, level, "text", false)
		})
	}
}

func TestReplaceAttr_TraceLevel(t *testing.T) {
	a := slog.Attr{Key: slog.LevelKey, Value: slog.AnyValue(internal.LevelTrace)}
	got := internal.ReplaceAttr(nil, a)
	if got.Value.String() != "TRACE" {
		t.Fatalf("expected TRACE, got %s", got.Value.String())
	}
}

func TestReplaceAttr_NonTraceLevelUnchanged(t *testing.T) {
	a := slog.Attr{Key: slog.LevelKey, Value: slog.AnyValue(slog.LevelInfo)}
	got := internal.ReplaceAttr(nil, a)
	if got.Value.Any() != slog.LevelInfo {
		t.Fatalf("expected INFO level unchanged, got %v", got.Value.Any())
	}
}

func TestReplaceAttr_SourceCleaning(t *testing.T) {
	src := &slog.Source{
		Function: "github.com/benbjohnson/litestream/db.(*DB).Replicate",
		File:     "github.com/benbjohnson/litestream/db.go",
		Line:     211,
	}
	a := slog.Attr{Key: slog.SourceKey, Value: slog.AnyValue(src)}
	got := internal.ReplaceAttr(nil, a)
	gotSrc := got.Value.Any().(*slog.Source)
	if gotSrc.File != "db.go" {
		t.Fatalf("expected db.go, got %s", gotSrc.File)
	}
}

func TestCleanSourcePath(t *testing.T) {
	tests := []struct {
		name string
		file string
		want string
	}{
		{
			name: "module prefix stripped",
			file: "github.com/benbjohnson/litestream/db.go",
			want: "db.go",
		},
		{
			name: "nested path",
			file: "github.com/benbjohnson/litestream/internal/internal.go",
			want: "internal/internal.go",
		},
		{
			name: "absolute with module path",
			file: "/Users/dev/go/pkg/mod/github.com/benbjohnson/litestream@v0.5.0/db.go",
			want: "db.go",
		},
		{
			name: "absolute checkout path",
			file: "/Users/dev/projects/litestream/db.go",
			want: "db.go",
		},
		{
			name: "absolute checkout nested path",
			file: "/workspace/litestream/internal/internal.go",
			want: "internal/internal.go",
		},
		{
			name: "no module prefix",
			file: "other/package/file.go",
			want: "other/package/file.go",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := &slog.Source{File: tt.file}
			internal.CleanSourcePath(src)
			if src.File != tt.want {
				t.Fatalf("got %s, want %s", src.File, tt.want)
			}
		})
	}
}
