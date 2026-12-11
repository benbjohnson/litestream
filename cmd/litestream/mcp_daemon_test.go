package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
)

func startFakeDaemonSocket(t *testing.T, handler http.Handler) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Unix domain sockets not supported on Windows")
	}
	dir, err := os.MkdirTemp("/tmp", "ls-mcp-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socketPath := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
	})
	return socketPath
}

func TestMCPDaemonToolsReadOnlyByDefault(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /list", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(litestream.ListResponse{
			Databases: []litestream.DatabaseSummary{{Path: "/data/app.db", Status: "replicating"}},
		})
	})
	mux.HandleFunc("GET /info", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(litestream.InfoResponse{
			Version:       "v0.5.20",
			PID:           4242,
			UptimeSeconds: 120,
			DatabaseCount: 1,
		})
	})
	socketPath := startFakeDaemonSocket(t, mux)

	session := newMCPTestSession(t, MCPOptions{SocketPath: socketPath})
	tools, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool, len(tools.Tools))
	for _, tool := range tools.Tools {
		names[tool.Name] = true
	}
	if !names["litestream_daemon_list"] || !names["litestream_daemon_info"] {
		t.Fatalf("expected read-only daemon tools registered, got %v", names)
	}
	for _, mut := range []string{"litestream_daemon_sync", "litestream_daemon_start", "litestream_daemon_stop", "litestream_daemon_register", "litestream_daemon_unregister"} {
		if names[mut] {
			t.Fatalf("mutating daemon tool %q should not be registered by default", mut)
		}
	}

	listRes := callMCPTool(t, session, "litestream_daemon_list", nil)
	dbs := listRes.StructuredContent.(map[string]any)["databases"].([]any)
	if len(dbs) != 1 || dbs[0].(map[string]any)["path"] != "/data/app.db" {
		t.Fatalf("unexpected daemon list: %v", listRes.StructuredContent)
	}

	infoRes := callMCPTool(t, session, "litestream_daemon_info", nil)
	if infoRes.StructuredContent.(map[string]any)["version"] != "v0.5.20" {
		t.Fatalf("unexpected daemon info: %v", infoRes.StructuredContent)
	}

	// Handler-level enforcement even if invoked directly without AllowDaemonMutations.
	client := newDaemonIPCClient(socketPath)
	defer client.close()
	_, syncHandler := newDaemonSyncTool(client, MCPOptions{SocketPath: socketPath, AllowDaemonMutations: false})
	if _, _, err := syncHandler(t.Context(), nil, daemonSyncInput{Path: "/data/app.db"}); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("expected mutation disabled error, got %v", err)
	}
}

func TestMCPDaemonToolsMutationsAndErrors(t *testing.T) {
	var mu sync.Mutex
	var receivedSyncTimeouts []int

	mux := http.NewServeMux()
	mux.HandleFunc("POST /sync", func(w http.ResponseWriter, r *http.Request) {
		var req litestream.SyncRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		receivedSyncTimeouts = append(receivedSyncTimeouts, req.Timeout)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(litestream.SyncResponse{Status: "synced", Path: req.Path, TXID: 10, ReplicatedTXID: 10})
	})
	mux.HandleFunc("POST /start", func(w http.ResponseWriter, r *http.Request) {
		var req litestream.StartRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(litestream.StartResponse{Status: "started", Path: req.Path, TXID: 10})
	})
	mux.HandleFunc("POST /stop", func(w http.ResponseWriter, r *http.Request) {
		var req litestream.StopRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(litestream.StopResponse{Status: "stopped", Path: req.Path, TXID: 10})
	})
	mux.HandleFunc("POST /register", func(w http.ResponseWriter, r *http.Request) {
		var req litestream.RegisterDatabaseRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(litestream.RegisterDatabaseResponse{Status: "registered", Path: req.Path})
	})
	mux.HandleFunc("POST /unregister", func(w http.ResponseWriter, r *http.Request) {
		var req litestream.UnregisterDatabaseRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Path == "/missing.db" {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(litestream.ErrorResponse{Error: "database not found"})
			return
		}
		_ = json.NewEncoder(w).Encode(litestream.UnregisterDatabaseResponse{Status: "unregistered", Path: req.Path, TXID: 10})
	})
	mux.HandleFunc("GET /redirect", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/info")
		w.WriteHeader(http.StatusFound)
		_ = json.NewEncoder(w).Encode(litestream.InfoResponse{Version: "sneaky"})
	})
	socketPath := startFakeDaemonSocket(t, mux)

	session := newMCPTestSession(t, MCPOptions{
		SocketPath:           socketPath,
		AllowDaemonMutations: true,
	})

	// Omitted timeout sends default (30) to daemon; oversized (999999) sends clamped (300).
	callMCPTool(t, session, "litestream_daemon_sync", map[string]any{"path": "/data/app.db"})
	callMCPTool(t, session, "litestream_daemon_sync", map[string]any{"path": "/data/app.db", "timeout": 999999})
	mu.Lock()
	gotTimeouts := append([]int(nil), receivedSyncTimeouts...)
	mu.Unlock()
	if len(gotTimeouts) != 2 || gotTimeouts[0] != defaultDaemonTimeoutSeconds || gotTimeouts[1] != maxDaemonTimeoutSeconds {
		t.Fatalf("daemon received timeouts=%v, want [%d %d]", gotTimeouts, defaultDaemonTimeoutSeconds, maxDaemonTimeoutSeconds)
	}

	startRes := callMCPTool(t, session, "litestream_daemon_start", map[string]any{"path": "/data/app.db"})
	if startRes.StructuredContent.(map[string]any)["status"] != "started" {
		t.Fatalf("unexpected start result: %v", startRes.StructuredContent)
	}

	stopRes := callMCPTool(t, session, "litestream_daemon_stop", map[string]any{"path": "/data/app.db"})
	if stopRes.StructuredContent.(map[string]any)["status"] != "stopped" {
		t.Fatalf("unexpected stop result: %v", stopRes.StructuredContent)
	}

	regRes := callMCPTool(t, session, "litestream_daemon_register", map[string]any{"path": "/data/new.db", "replica_url": "file:///tmp/rep"})
	if regRes.StructuredContent.(map[string]any)["status"] != "registered" {
		t.Fatalf("unexpected register result: %v", regRes.StructuredContent)
	}

	unregRes := callMCPTool(t, session, "litestream_daemon_unregister", map[string]any{"path": "/data/new.db"})
	if unregRes.StructuredContent.(map[string]any)["status"] != "unregistered" {
		t.Fatalf("unexpected unregister result: %v", unregRes.StructuredContent)
	}

	// Daemon error response propagation.
	callMCPToolError(t, session, "litestream_daemon_unregister", map[string]any{"path": "/missing.db"}, "database not found")

	// Negative timeout rejected before dialing.
	callMCPToolError(t, session, "litestream_daemon_sync", map[string]any{"path": "/data/app.db", "timeout": -5}, "non-negative")

	// 3xx redirect must be rejected rather than decoded as success.
	client := newDaemonIPCClient(socketPath)
	defer client.close()
	var info litestream.InfoResponse
	if err := client.do(t.Context(), http.MethodGet, "/redirect", nil, 5*time.Second, &info); err == nil || !strings.Contains(err.Error(), "302") {
		t.Fatalf("expected 302 rejection, got %v", err)
	}

	// Remote/pinned mode disables litestream_daemon_register even when mutations are enabled.
	_, regHandler := newDaemonRegisterTool(client, MCPOptions{SocketPath: socketPath, AllowDaemonMutations: true, PinConfig: true})
	if _, _, err := regHandler(t.Context(), nil, daemonRegisterInput{Path: "/data/new.db", ReplicaURL: "file:///tmp/rep"}); err == nil || !strings.Contains(err.Error(), "pinned") {
		t.Fatalf("expected pinned-config rejection for register, got %v", err)
	}

	// Missing socket produces a clear error.
	badSession := newMCPTestSession(t, MCPOptions{SocketPath: filepath.Join(t.TempDir(), "nonexistent.sock")})
	callMCPToolError(t, badSession, "litestream_daemon_info", nil, "daemon control socket")
}

func TestMCPCommandDaemonFlagPrecedence(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "litestream.yml")
	cfg := "socket:\n  enabled: true\n  path: /tmp/from-yaml.sock\nmcp-allow-daemon-mutations: true\n"
	if err := os.WriteFile(cfgFile, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotOpts MCPOptions
	cmd := &MCPCommand{
		runStdio: func(_ context.Context, s *MCPServer) error {
			gotOpts = s.opts
			return nil
		},
	}
	if err := cmd.Run(t.Context(), []string{"-config", cfgFile, "-allow-daemon-mutations=false"}); err != nil {
		t.Fatal(err)
	}
	if gotOpts.SocketPath != "/tmp/from-yaml.sock" {
		t.Fatalf("SocketPath=%q, want /tmp/from-yaml.sock", gotOpts.SocketPath)
	}
	if gotOpts.AllowDaemonMutations {
		t.Fatal("expected explicit -allow-daemon-mutations=false to override YAML true")
	}
}

func TestNormalizeDaemonTimeout(t *testing.T) {
	neg := -1
	if _, _, err := normalizeDaemonTimeout(&neg); err == nil {
		t.Fatal("expected error for negative timeout")
	}
	if sec, d, err := normalizeDaemonTimeout(nil); err != nil || sec != defaultDaemonTimeoutSeconds || d != defaultDaemonTimeoutSeconds*time.Second {
		t.Fatalf("normalize(nil) = %d, %v, %v", sec, d, err)
	}
	huge := 999999
	if sec, d, err := normalizeDaemonTimeout(&huge); err != nil || sec != maxDaemonTimeoutSeconds || d != maxDaemonTimeoutSeconds*time.Second {
		t.Fatalf("normalize(999999) = %d, %v, %v", sec, d, err)
	}
}
