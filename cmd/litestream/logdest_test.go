package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream/internal"
)

// A Windows service has no stdout: once ReadConfigFile has set up logging,
// both startup warnings and subsequent logs must reach the service's handler
// (the Event Log).
func TestReadConfigFile_KeepsServiceLog(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")

	var svcLog bytes.Buffer
	oldDefault, oldHandler := slog.Default(), newServiceLogHandler
	t.Cleanup(func() { slog.SetDefault(oldDefault); newServiceLogHandler = oldHandler })
	newServiceLogHandler = func(cfg internal.LoggingConfig) slog.Handler {
		return internal.NewLogHandler(&svcLog, cfg.Level, cfg.Type, cfg.Source)
	}

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfg := "levels:\n  - interval: 5m\nsnapshot:\n  interval: 1h\n  retention: 30m\nlogging:\n  level: warn\ndbs:\n  - path: " + filepath.ToSlash(filepath.Join(dir, "x.db")) + "\n"
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(cfgPath, false); err != nil {
		t.Fatal(err)
	}

	if got := strings.Count(svcLog.String(), "snapshot retention is shorter than snapshot interval"); got != 1 {
		t.Fatalf("service log got %d snapshot retention warnings, want 1: %q", got, svcLog.String())
	}

	slog.Warn("after config load")
	slog.Info("below the configured level")

	if s := svcLog.String(); !strings.Contains(s, "after config load") {
		t.Fatalf("service log lacks the line logged after the config was read: %q", s)
	} else if strings.Contains(s, "below the configured level") {
		t.Fatalf("service log ignores logging.level: %q", s)
	}
}

func TestReadConfigFile_ServiceLogJSONAndSource(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")

	var svcLog bytes.Buffer
	oldDefault, oldHandler := slog.Default(), newServiceLogHandler
	t.Cleanup(func() { slog.SetDefault(oldDefault); newServiceLogHandler = oldHandler })
	newServiceLogHandler = func(cfg internal.LoggingConfig) slog.Handler {
		return internal.NewLogHandler(&svcLog, cfg.Level, cfg.Type, cfg.Source)
	}

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfg := "logging:\n  level: info\n  type: json\n  source: true\ndbs:\n  - path: " + filepath.ToSlash(filepath.Join(dir, "x.db")) + "\n"
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(cfgPath, false); err != nil {
		t.Fatal(err)
	}

	slog.Info("json service line")

	var rec struct {
		Level  string `json:"level"`
		Msg    string `json:"msg"`
		Source struct {
			File string `json:"file"`
			Line int    `json:"line"`
		} `json:"source"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(svcLog.Bytes()), &rec); err != nil {
		t.Fatalf("expected valid JSON log record, got %q: %v", svcLog.String(), err)
	}
	if rec.Level != "INFO" || rec.Msg != "json service line" {
		t.Fatalf("unexpected JSON record: %+v", rec)
	}
	if !strings.HasSuffix(rec.Source.File, "logdest_test.go") || rec.Source.Line == 0 {
		t.Fatalf("expected source file and line in JSON record, got %+v", rec.Source)
	}
}

func TestReadConfigFile_ServiceLogEnvOverride(t *testing.T) {
	t.Setenv("LOG_LEVEL", "info")

	var svcLog bytes.Buffer
	oldDefault, oldHandler := slog.Default(), newServiceLogHandler
	t.Cleanup(func() { slog.SetDefault(oldDefault); newServiceLogHandler = oldHandler })
	newServiceLogHandler = func(cfg internal.LoggingConfig) slog.Handler {
		return internal.NewLogHandler(&svcLog, cfg.Level, cfg.Type, cfg.Source)
	}

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfg := "logging:\n  level: error\ndbs:\n  - path: " + filepath.ToSlash(filepath.Join(dir, "x.db")) + "\n"
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(cfgPath, false); err != nil {
		t.Fatal(err)
	}

	slog.Info("env override")
	if !strings.Contains(svcLog.String(), "env override") {
		t.Fatalf("service log did not honor LOG_LEVEL override: %q", svcLog.String())
	}
}

func TestLevelRouter(t *testing.T) {
	var info, warn, errs bytes.Buffer
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	log := slog.New(levelRouter{
		info:  slog.NewTextHandler(&info, opts),
		warn:  slog.NewTextHandler(&warn, opts),
		error: slog.NewTextHandler(&errs, opts),
	}).With("db", "x.db")

	log.Debug("d")
	log.Info("i")
	log.Warn("w")
	log.Error("e")

	for _, c := range []struct {
		name string
		buf  *bytes.Buffer
		want string
	}{{"info", &info, "msg=i"}, {"warn", &warn, "msg=w"}, {"error", &errs, "msg=e"}} {
		s := c.buf.String()
		if strings.Count(s, "\n") != 1 || !strings.Contains(s, c.want) || !strings.Contains(s, "db=x.db") {
			t.Errorf("%s handler got %q, want one line with %s and db=x.db", c.name, s, c.want)
		}
	}
}
