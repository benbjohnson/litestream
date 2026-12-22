package main

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A Windows service has no stdout: once ReadConfigFile has set up logging,
// the log must still reach the service's handler (the Event Log).
func TestReadConfigFile_KeepsServiceLog(t *testing.T) {
	var svcLog bytes.Buffer
	oldDefault, oldHandler := slog.Default(), newServiceLogHandler
	t.Cleanup(func() { slog.SetDefault(oldDefault); newServiceLogHandler = oldHandler })
	newServiceLogHandler = func(level slog.Leveler) slog.Handler {
		return slog.NewTextHandler(&svcLog, &slog.HandlerOptions{Level: level})
	}

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfg := "logging:\n  level: warn\ndbs:\n  - path: " + filepath.ToSlash(filepath.Join(dir, "x.db")) + "\n"
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(cfgPath, false); err != nil {
		t.Fatal(err)
	}

	slog.Warn("after config load")
	slog.Info("below the configured level")

	if s := svcLog.String(); !strings.Contains(s, "after config load") {
		t.Fatalf("service log lacks the line logged after the config was read: %q", s)
	} else if strings.Contains(s, "below the configured level") {
		t.Fatalf("service log ignores logging.level: %q", s)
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
