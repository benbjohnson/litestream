package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	_ "modernc.org/sqlite"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

func setupMCPFixture(t *testing.T, dbName string) (dbPath, replicaDir, configPath string) {
	t.Helper()

	dir := t.TempDir()
	dbPath = filepath.Join(dir, dbName)
	replicaDir = filepath.Join(dir, "replica")

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items (name) VALUES ('hello');`); err != nil {
		_ = sqldb.Close()
		t.Fatal(err)
	}

	db := litestream.NewDB(dbPath)
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(replicaDir))
	if err := db.Open(); err != nil {
		_ = sqldb.Close()
		t.Fatal(err)
	}
	// Initial sync uploads the base snapshot to L9; a second write creates an L0 increment.
	if err := db.Sync(t.Context()); err != nil {
		_ = sqldb.Close()
		_ = db.Close(t.Context())
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		_ = sqldb.Close()
		_ = db.Close(t.Context())
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO items (name) VALUES ('world');`); err != nil {
		_ = sqldb.Close()
		_ = db.Close(t.Context())
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		_ = db.Close(t.Context())
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		_ = db.Close(t.Context())
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		_ = db.Close(t.Context())
		t.Fatal(err)
	}
	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	configPath = filepath.Join(dir, "litestream.yml")
	cfg := fmt.Sprintf("dbs:\n  - path: %q\n    replica:\n      type: file\n      path: %q\n", dbPath, replicaDir)
	if err := os.WriteFile(configPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return dbPath, replicaDir, configPath
}

func TestMCPServerTools(t *testing.T) {
	const version = "v1.2.3-mcp-test"
	setVersion(t, version)

	server, err := NewMCP(t.Context(), "/etc/litestream.yml")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "v1.0.0"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: httpServer.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	})

	initializeResult := session.InitializeResult()
	if initializeResult == nil || initializeResult.ServerInfo == nil {
		t.Fatal("initialize result or server info is nil")
	}
	if got, want := initializeResult.ServerInfo.Name, "Litestream MCP Server"; got != want {
		t.Fatalf("server name=%q, want %q", got, want)
	}
	if got := initializeResult.ServerInfo.Version; got != version {
		t.Fatalf("server version=%q, want %q", got, version)
	}
	capabilities := jsonObject(t, initializeResult.Capabilities)
	if _, ok := capabilities["logging"]; ok {
		t.Error("logging capability is present")
	}
	if initializeResult.Capabilities.Tools == nil || initializeResult.Capabilities.Tools.ListChanged {
		t.Fatalf("tools capability=%#v, want non-nil with ListChanged=false", initializeResult.Capabilities.Tools)
	}

	result, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	tests := map[string]struct {
		readOnly    bool
		destructive bool
		properties  map[string]string
		required    []string
	}{
		"litestream_databases": {readOnly: true, properties: map[string]string{"config": "string"}},
		"litestream_info":      {readOnly: true, properties: map[string]string{"config": "string"}},
		"litestream_restore": {
			destructive: true,
			properties: map[string]string{
				"config":            "string",
				"if_db_not_exists":  "boolean",
				"if_replica_exists": "boolean",
				"integrity_check":   "string",
				"o":                 "string",
				"output":            "string",
				"parallelism":       "string",
				"path":              "string",
				"timestamp":         "string",
				"txid":              "string",
			},
			required: []string{"path"},
		},
		"litestream_restore_plan": {
			readOnly: true,
			properties: map[string]string{
				"config":    "string",
				"output":    "string",
				"path":      "string",
				"timestamp": "string",
				"txid":      "string",
			},
			required: []string{"path"},
		},
		"litestream_ltx":     {readOnly: true, properties: map[string]string{"config": "string", "path": "string"}, required: []string{"path"}},
		"litestream_version": {readOnly: true},
		"litestream_status":  {readOnly: true, properties: map[string]string{"config": "string", "path": "string"}},
		"litestream_reset":   {destructive: true, properties: map[string]string{"config": "string", "path": "string"}, required: []string{"path"}},
	}

	if got, want := len(result.Tools), len(tests); got != want {
		t.Fatalf("tool count=%d, want %d", got, want)
	}
	for _, tool := range result.Tools {
		test, ok := tests[tool.Name]
		if !ok {
			t.Errorf("unexpected tool %q", tool.Name)
			continue
		}
		if tool.Annotations == nil {
			t.Errorf("%s annotations are nil", tool.Name)
			continue
		}
		if got := tool.Annotations.ReadOnlyHint; got != test.readOnly {
			t.Errorf("%s readOnlyHint=%t, want %t", tool.Name, got, test.readOnly)
		}
		if test.destructive {
			if tool.Annotations.DestructiveHint == nil || !*tool.Annotations.DestructiveHint {
				t.Errorf("%s destructiveHint=%v, want true", tool.Name, tool.Annotations.DestructiveHint)
			}
		} else if tool.Annotations.DestructiveHint != nil {
			t.Errorf("%s destructiveHint=%v, want nil", tool.Name, *tool.Annotations.DestructiveHint)
		}

		inputSchema := jsonObject(t, tool.InputSchema)
		if _, hasPattern := inputSchema["patternProperties"]; hasPattern {
			t.Errorf("%s input schema unexpectedly uses patternProperties", tool.Name)
		}
		properties := schemaProperties(t, inputSchema)
		if got, want := slices.Sorted(maps.Keys(properties)), slices.Sorted(maps.Keys(test.properties)); !reflect.DeepEqual(got, want) {
			t.Errorf("%s input properties=%v, want %v", tool.Name, got, want)
		}
		if got := schemaRequired(inputSchema); !reflect.DeepEqual(got, test.required) {
			t.Errorf("%s required properties=%v, want %v", tool.Name, got, test.required)
		}
	}

	meta := map[string]any{
		mcp.MetaKeyProtocolVersion:    "2026-07-28",
		mcp.MetaKeyClientInfo:         map[string]any{"name": "test-client", "version": "v1.0.0"},
		mcp.MetaKeyClientCapabilities: map[string]any{},
	}
	rawResponse, _ := postMCPRequest(t, httpServer.URL, "tools/list", "2026-07-28", map[string]any{"_meta": meta}, nil)
	assertMCPResultCaching(t, rawResponse["result"].(map[string]any), "public")

	discoverResponse, _ := postMCPRequest(t, httpServer.URL, "server/discover", "2026-07-28", map[string]any{"_meta": meta}, nil)
	assertMCPResultCaching(t, discoverResponse["result"].(map[string]any), "public")

	callResult := callMCPTool(t, session, "litestream_version", map[string]any{})
	if got, want := callResult.StructuredContent, map[string]any{"version": version}; !reflect.DeepEqual(got, want) {
		t.Fatalf("version structured content=%v, want %v", got, want)
	}
	if got, want := textContent(t, callResult), version+"\n"; got != want {
		t.Fatalf("version text content=%q, want %q", got, want)
	}
}

func TestMCPInProcessToolsWithoutPATH(t *testing.T) {
	t.Setenv("PATH", "")
	const version = "v1.2.3-inprocess"
	setVersion(t, version)

	dbPath, replicaDir, configPath := setupMCPFixture(t, "my app db.sqlite")
	session := newMCPTestSession(t, MCPOptions{ConfigPath: configPath})

	t.Run("databases", func(t *testing.T) {
		res := callMCPTool(t, session, "litestream_databases", map[string]any{"config": ""})
		sc := res.StructuredContent.(map[string]any)
		dbs := sc["databases"].([]any)
		if len(dbs) != 1 {
			t.Fatalf("databases=%v, want 1", dbs)
		}
		entry := dbs[0].(map[string]any)
		if entry["path"] != dbPath || entry["replica"] != "file" {
			t.Fatalf("unexpected database entry: %v", entry)
		}
	})

	t.Run("info", func(t *testing.T) {
		res := callMCPTool(t, session, "litestream_info", nil)
		sc := res.StructuredContent.(map[string]any)
		if sc["version"] != version {
			t.Fatalf("info version=%v, want %q", sc["version"], version)
		}
		if sc["config_path"] != configPath {
			t.Fatalf("info config_path=%v, want %q", sc["config_path"], configPath)
		}
		dbs := sc["databases"].([]any)
		if len(dbs) != 1 {
			t.Fatalf("info databases=%v, want 1", dbs)
		}
		entry := dbs[0].(map[string]any)
		if entry["path"] != dbPath {
			t.Fatalf("info db path=%v, want %q", entry["path"], dbPath)
		}
		if files := entry["ltx_files"].([]any); len(files) == 0 {
			t.Fatalf("expected non-empty LTX files for %q", dbPath)
		}
	})

	t.Run("ltx configured path and replica URL", func(t *testing.T) {
		res := callMCPTool(t, session, "litestream_ltx", map[string]any{"path": dbPath})
		files := res.StructuredContent.(map[string]any)["files"].([]any)
		if len(files) == 0 {
			t.Fatal("expected LTX files for configured DB path")
		}

		urlRes := callMCPTool(t, session, "litestream_ltx", map[string]any{"path": testingutil.FileURL(replicaDir)})
		urlFiles := urlRes.StructuredContent.(map[string]any)["files"].([]any)
		if len(urlFiles) != len(files) {
			t.Fatalf("URL LTX file count=%d, want %d", len(urlFiles), len(files))
		}
	})

	t.Run("status", func(t *testing.T) {
		res := callMCPTool(t, session, "litestream_status", map[string]any{"path": dbPath})
		statuses := res.StructuredContent.(map[string]any)["statuses"].([]any)
		if len(statuses) != 1 {
			t.Fatalf("statuses=%v, want 1", statuses)
		}
		st := statuses[0].(map[string]any)
		if st["database"] != dbPath || st["status"] != "ok" {
			t.Fatalf("unexpected status: %v", st)
		}
	})

	t.Run("restore and verify SQLite contents", func(t *testing.T) {
		outPath := filepath.Join(t.TempDir(), "restored.db")
		res := callMCPTool(t, session, "litestream_restore", map[string]any{
			"path":   dbPath,
			"output": outPath,
		})
		sc := res.StructuredContent.(map[string]any)
		if sc["skipped"] != false {
			t.Fatalf("expected skipped=false, got %v", sc["skipped"])
		}
		if sc["db_path"] != outPath {
			t.Fatalf("db_path=%v, want %q", sc["db_path"], outPath)
		}
		if sc["txid"] == "" {
			t.Fatal("expected non-empty txid")
		}

		sqldb, err := sql.Open("sqlite", outPath)
		if err != nil {
			t.Fatal(err)
		}
		defer sqldb.Close()
		var count int
		if err := sqldb.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("restored row count=%d, want 2", count)
		}

		skipRes := callMCPTool(t, session, "litestream_restore", map[string]any{
			"path":             dbPath,
			"output":           outPath,
			"if_db_not_exists": true,
		})
		skipSC := skipRes.StructuredContent.(map[string]any)
		if skipSC["skipped"] != true || skipSC["skip_reason"] != "db_exists" {
			t.Fatalf("expected db_exists skip, got %v", skipSC)
		}

		legacyOut := filepath.Join(t.TempDir(), "legacy.db")
		legacyRes := callMCPTool(t, session, "litestream_restore", map[string]any{
			"path": testingutil.FileURL(replicaDir),
			"o":    legacyOut,
		})
		if legacyRes.StructuredContent.(map[string]any)["db_path"] != legacyOut {
			t.Fatalf("unexpected legacy restore result: %v", legacyRes.StructuredContent)
		}
	})

	t.Run("restore skips when no backups and if_replica_exists", func(t *testing.T) {
		emptyReplica := t.TempDir()
		outPath := filepath.Join(t.TempDir(), "empty.db")
		res := callMCPTool(t, session, "litestream_restore", map[string]any{
			"path":              testingutil.FileURL(emptyReplica),
			"output":            outPath,
			"if_replica_exists": true,
		})
		sc := res.StructuredContent.(map[string]any)
		if sc["skipped"] != true || sc["skip_reason"] != "no_backups" {
			t.Fatalf("expected no_backups skip, got %v", sc)
		}
	})

	t.Run("restore protects existing SQLite sidecars", func(t *testing.T) {
		outPath := filepath.Join(t.TempDir(), "sidecar.db")
		if err := os.WriteFile(outPath+"-wal", []byte("stale-wal"), 0o600); err != nil {
			t.Fatal(err)
		}
		callMCPToolError(t, session, "litestream_restore", map[string]any{
			"path":   dbPath,
			"output": outPath,
		}, "sidecar")
	})

	t.Run("restore preserves empty output when no backups", func(t *testing.T) {
		outPath := filepath.Join(t.TempDir(), "empty.db")
		if err := os.WriteFile(outPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		res := callMCPTool(t, session, "litestream_restore", map[string]any{
			"path":              "file://" + t.TempDir(),
			"output":            outPath,
			"if_replica_exists": true,
		})
		sc := res.StructuredContent.(map[string]any)
		if sc["skipped"] != true || sc["skip_reason"] != "no_backups" {
			t.Fatalf("expected no_backups skip, got %v", sc)
		}
		if info, err := os.Stat(outPath); err != nil || info.Size() != 0 {
			t.Fatalf("empty output was not preserved: %v", err)
		}
		if dirs, err := filepath.Glob(filepath.Join(filepath.Dir(outPath), ".litestream-restore-*")); err != nil || len(dirs) != 0 {
			t.Fatalf("staging directories remain: %v, %v", dirs, err)
		}
	})

	t.Run("reset clears local metadata", func(t *testing.T) {
		res := callMCPTool(t, session, "litestream_reset", map[string]any{"path": dbPath})
		sc := res.StructuredContent.(map[string]any)
		if sc["reset"] != true {
			t.Fatalf("expected reset=true, got %v", sc)
		}
	})

	t.Run("restore_plan previews without touching existing output and enforces legacy v0.3 guard", func(t *testing.T) {
		existingOut := filepath.Join(t.TempDir(), "existing.db")
		if err := os.WriteFile(existingOut, []byte("keep-me"), 0o600); err != nil {
			t.Fatal(err)
		}
		planRes := callMCPTool(t, session, "litestream_restore_plan", map[string]any{
			"path":   testingutil.FileURL(replicaDir),
			"output": existingOut,
		})
		sc := planRes.StructuredContent.(map[string]any)
		files := sc["files"].([]any)
		if len(files) == 0 {
			t.Fatal("expected non-empty restore plan files")
		}
		// Existing output file must remain completely untouched.
		data, err := os.ReadFile(existingOut)
		if err != nil || string(data) != "keep-me" {
			t.Fatalf("restore_plan modified existing file: data=%q err=%v", data, err)
		}

		// Legacy v0.3 generation present -> automatic preview must reject, explicit txid must succeed.
		if err := os.MkdirAll(filepath.Join(replicaDir, "generations", "0000000000000001"), 0o755); err != nil {
			t.Fatal(err)
		}
		callMCPToolError(t, session, "litestream_restore_plan", map[string]any{
			"path":   testingutil.FileURL(replicaDir),
			"output": existingOut,
		}, "legacy v0.3")

		maxTXID := sc["max_txid"].(string)
		txidPlan := callMCPTool(t, session, "litestream_restore_plan", map[string]any{
			"path":   testingutil.FileURL(replicaDir),
			"output": existingOut,
			"txid":   maxTXID,
		})
		if txidPlan.StructuredContent.(map[string]any)["max_txid"] != maxTXID {
			t.Fatalf("unexpected explicit txid plan: %v", txidPlan.StructuredContent)
		}
	})

	t.Run("restore integrity_check modes", func(t *testing.T) {
		for _, mode := range []string{"none", "quick", "full"} {
			outPath := filepath.Join(t.TempDir(), mode+".db")
			res := callMCPTool(t, session, "litestream_restore", map[string]any{
				"path":            dbPath,
				"output":          outPath,
				"integrity_check": mode,
			})
			if got := res.StructuredContent.(map[string]any)["integrity_check"]; got != mode {
				t.Fatalf("integrity_check=%v, want %q", got, mode)
			}
		}
		callMCPToolError(t, session, "litestream_restore", map[string]any{
			"path":            dbPath,
			"output":          filepath.Join(t.TempDir(), "bad.db"),
			"integrity_check": "bogus",
		}, "invalid integrity_check")
	})

	t.Run("redactSourceURL strips credentials", func(t *testing.T) {
		got := redactSourceURL("s3://user:supersecret@bucket/prefix?secret-access-key=mykey&region=us-east-1")
		if strings.Contains(got, "supersecret") || strings.Contains(got, "mykey") {
			t.Fatalf("credentials leaked in redacted URL: %q", got)
		}
		if !strings.Contains(got, "region=us-east-1") {
			t.Fatalf("expected non-sensitive query param preserved: %q", got)
		}
	})
}

func TestMCPGuardsAgainstManagedDBMutations(t *testing.T) {
	dbPath, _, configPath := setupMCPFixture(t, "managed.db")
	session := newMCPTestSession(t, MCPOptions{
		ConfigPath:     configPath,
		ManagedDBPaths: func() []string { return []string{dbPath} },
	})

	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": dbPath}, "actively managed")
	callMCPToolError(t, session, "litestream_reset", map[string]any{"path": dbPath}, "actively managed")

	// Symlinked parent directory pointing at the same managed database must also be rejected.
	if runtime.GOOS != "windows" {
		linkDir := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(filepath.Dir(dbPath), linkDir); err != nil {
			t.Fatal(err)
		}
		aliasPath := filepath.Join(linkDir, filepath.Base(dbPath))
		callMCPToolError(t, session, "litestream_reset", map[string]any{"path": aliasPath}, "actively managed")
	}
}

func TestMCPRemotePolicyEnforcement(t *testing.T) {
	dbPath, _, configPath := setupMCPFixture(t, "remote.db")
	allowedDir := t.TempDir()
	outsideDir := t.TempDir()

	session := newMCPTestSession(t, MCPOptions{
		ConfigPath:        configPath,
		AuthToken:         "secret-token",
		AllowedRestoreDir: allowedDir,
	})

	callMCPToolError(t, session, "litestream_databases", map[string]any{"config": "/other.yml"}, "pinned")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": dbPath, "output": filepath.Join(outsideDir, "bad.db")}, "outside allowed restore directory")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": dbPath, "o": filepath.Join(outsideDir, "bad.db")}, "outside allowed restore directory")

	okOut := filepath.Join(allowedDir, "ok.db")
	callMCPTool(t, session, "litestream_restore", map[string]any{"path": dbPath, "output": okOut})
}

func TestMCPPathAdmissionCancelableAndReclaims(t *testing.T) {
	admission := newPathAdmission()
	target := filepath.Join(t.TempDir(), "dest.db")

	release, err := admission.acquire(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}

	waitCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := admission.acquire(waitCtx, target); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded while locked, got %v", err)
	}

	release()

	admission.mu.Lock()
	remaining := len(admission.entries)
	admission.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected entries reclaimed, got %d", remaining)
	}
}

func TestReadConfigNoLogSideEffects(t *testing.T) {
	if _, err := ReadConfigNoLog("-", true); err == nil {
		t.Fatal("expected error for stdin config in ReadConfigNoLog")
	}

	origLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(origLogger) })
	sentinel := slog.New(slog.NewTextHandler(io.Discard, nil))
	slog.SetDefault(sentinel)

	cfgFile := filepath.Join(t.TempDir(), "litestream.yml")
	if err := os.WriteFile(cfgFile, []byte("logging:\n  stderr: false\n  level: debug\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigNoLog(cfgFile, true); err != nil {
		t.Fatal(err)
	}
	if slog.Default() != sentinel {
		t.Fatal("ReadConfigNoLog mutated the global slog.Default() logger")
	}
}

func TestMCPToolsRequirePath(t *testing.T) {
	tools := []string{"litestream_restore", "litestream_ltx", "litestream_reset"}
	tests := []struct {
		name      string
		arguments map[string]any
	}{
		{name: "missing", arguments: map[string]any{}},
		{name: "wrong type", arguments: map[string]any{"path": true}},
		{name: "empty", arguments: map[string]any{"path": ""}},
		{name: "whitespace", arguments: map[string]any{"path": "   "}},
	}

	for _, tool := range tools {
		for _, test := range tests {
			t.Run(tool+"/"+test.name, func(t *testing.T) {
				session := newMCPTestSession(t, MCPOptions{})
				callMCPToolError(t, session, tool, test.arguments, "path")
			})
		}
	}
}

func TestRestoreToolRejectsInvalidAlias(t *testing.T) {
	for _, value := range []any{true, 42, nil} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			session := newMCPTestSession(t, MCPOptions{})
			callMCPToolError(t, session, "litestream_restore", map[string]any{"path": "/tmp/db", "o": value}, "o")
		})
	}
}

func assertMCPResultCaching(t *testing.T, result map[string]any, wantScope string) {
	t.Helper()

	if got, want := result["ttlMs"], float64(mcpCatalogCacheTTL/time.Millisecond); got != want {
		t.Errorf("ttlMs=%v, want %v", got, want)
	}
	if got := result["cacheScope"]; got != wantScope {
		t.Errorf("cacheScope=%v, want %q", got, wantScope)
	}
}

func TestMCPServerAbandonedSession(t *testing.T) {
	server, err := NewMCP(t.Context(), "/etc/litestream.yml")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	response, header := postMCPRequest(t, httpServer.URL, "initialize", "", map[string]any{
		"protocolVersion": "2025-11-25",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "test-client", "version": "v1.0.0"},
	}, nil)
	if _, ok := response["result"].(map[string]any); !ok {
		t.Fatalf("initialize result=%T, want map[string]any", response["result"])
	}
	if got := header.Get("Mcp-Session-Id"); got != "" {
		t.Fatalf("abandoned session ID=%q, want empty", got)
	}
}

func TestMCPServerCrossOriginProtection(t *testing.T) {
	server, err := NewMCPWithOptions(t.Context(), MCPOptions{
		ConfigPath:     "/etc/litestream.yml",
		AllowedOrigins: []string{"https://allowed.example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	body := mustMarshalMCPInitialize(t)

	tests := []struct {
		name       string
		method     string
		origins    []string
		fetchSite  string
		wantStatus int
	}{
		{name: "POST without Origin", method: http.MethodPost, wantStatus: http.StatusOK},
		{name: "GET without Origin", method: http.MethodGet, wantStatus: http.StatusMethodNotAllowed},
		{name: "HEAD without Origin", method: http.MethodHead, wantStatus: http.StatusMethodNotAllowed},
		{name: "OPTIONS without Origin", method: http.MethodOptions, wantStatus: http.StatusMethodNotAllowed},
		{name: "POST with foreign Origin", method: http.MethodPost, origins: []string{"https://evil.example.com"}, wantStatus: http.StatusForbidden},
		{name: "POST with foreign Origin and forged Sec-Fetch-Site", method: http.MethodPost, origins: []string{"https://evil.example.com"}, fetchSite: "same-origin", wantStatus: http.StatusForbidden},
		{name: "POST with same host wrong scheme", method: http.MethodPost, origins: []string{strings.Replace(httpServer.URL, "http://", "https://", 1)}, wantStatus: http.StatusForbidden},
		{name: "POST with exact same Origin", method: http.MethodPost, origins: []string{httpServer.URL}, wantStatus: http.StatusOK},
		{name: "GET with foreign Origin", method: http.MethodGet, origins: []string{"https://evil.example.com"}, wantStatus: http.StatusForbidden},
		{name: "HEAD with foreign Origin", method: http.MethodHead, origins: []string{"https://evil.example.com"}, wantStatus: http.StatusForbidden},
		{name: "OPTIONS with foreign Origin", method: http.MethodOptions, origins: []string{"https://evil.example.com"}, wantStatus: http.StatusForbidden},
		{name: "POST with null Origin", method: http.MethodPost, origins: []string{"null"}, wantStatus: http.StatusForbidden},
		{name: "POST with malformed Origin", method: http.MethodPost, origins: []string{"not-a-url"}, wantStatus: http.StatusForbidden},
		{name: "POST with duplicate Origin", method: http.MethodPost, origins: []string{"https://allowed.example.com", "https://evil.example.com"}, wantStatus: http.StatusForbidden},
		{name: "POST with allowed Origin", method: http.MethodPost, origins: []string{"https://allowed.example.com"}, wantStatus: http.StatusOK},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(t.Context(), test.method, httpServer.URL, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Accept", "application/json, text/event-stream")
			for _, origin := range test.origins {
				request.Header.Add("Origin", origin)
			}
			if test.fetchSite != "" {
				request.Header.Set("Sec-Fetch-Site", test.fetchSite)
			}

			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			data, readErr := io.ReadAll(response.Body)
			closeErr := response.Body.Close()
			if err := errors.Join(readErr, closeErr); err != nil {
				t.Fatal(err)
			}
			if got := response.StatusCode; got != test.wantStatus {
				t.Fatalf("status=%d, want %d: %s", got, test.wantStatus, data)
			}
		})
	}
}

func TestMCPServerBearerAuth(t *testing.T) {
	const token = "super-secret-token-value"
	server, err := NewMCPWithOptions(t.Context(), MCPOptions{
		ConfigPath: "/etc/litestream.yml",
		AuthToken:  token,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	body := mustMarshalMCPInitialize(t)

	tests := []struct {
		name        string
		authHeaders []string
		origin      string
		wantStatus  int
		wantWWWAuth string
	}{
		{name: "missing authorization header", wantStatus: http.StatusUnauthorized, wantWWWAuth: "Bearer"},
		{name: "malformed authorization header", authHeaders: []string{"Basic dXNlcjpwYXNz"}, wantStatus: http.StatusUnauthorized, wantWWWAuth: "Bearer"},
		{name: "wrong bearer token", authHeaders: []string{"Bearer wrong-token"}, wantStatus: http.StatusUnauthorized, wantWWWAuth: "invalid_token"},
		{name: "duplicate authorization headers", authHeaders: []string{"Bearer " + token, "Bearer " + token}, wantStatus: http.StatusUnauthorized, wantWWWAuth: "Bearer"},
		{name: "foreign origin rejected before auth challenge", origin: "https://evil.example.com", wantStatus: http.StatusForbidden},
		{name: "valid bearer token", authHeaders: []string{"Bearer " + token}, wantStatus: http.StatusOK},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, httpServer.URL, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			for _, h := range test.authHeaders {
				req.Header.Add("Authorization", h)
			}
			if test.origin != "" {
				req.Header.Set("Origin", test.origin)
			}

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			data, readErr := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			if err := errors.Join(readErr, closeErr); err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != test.wantStatus {
				t.Fatalf("status=%d, want %d: %s", resp.StatusCode, test.wantStatus, data)
			}
			if test.wantWWWAuth != "" {
				if got := resp.Header.Get("WWW-Authenticate"); !strings.Contains(got, test.wantWWWAuth) {
					t.Fatalf("WWW-Authenticate=%q, want substring %q", got, test.wantWWWAuth)
				}
			}
		})
	}

	meta := map[string]any{
		mcp.MetaKeyProtocolVersion:    "2026-07-28",
		mcp.MetaKeyClientInfo:         map[string]any{"name": "test-client", "version": "v1.0.0"},
		mcp.MetaKeyClientCapabilities: map[string]any{},
	}
	rawResponse, _ := postMCPRequest(t, httpServer.URL, "tools/list", "2026-07-28", map[string]any{"_meta": meta}, map[string]string{
		"Authorization": "Bearer " + token,
	})
	assertMCPResultCaching(t, rawResponse["result"].(map[string]any), "private")
}

func TestParseConfigMCPAuthTokenValidation(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr bool
	}{
		{name: "omitted", yaml: "mcp-addr: 127.0.0.1:3001\n", wantErr: false},
		{name: "valid token", yaml: "mcp-addr: 127.0.0.1:3001\nmcp-auth-token: secret-123\n", wantErr: false},
		{name: "empty string", yaml: "mcp-addr: 127.0.0.1:3001\nmcp-auth-token: \"\"\n", wantErr: true},
		{name: "null value", yaml: "mcp-addr: 127.0.0.1:3001\nmcp-auth-token: null\n", wantErr: true},
		{name: "unset env var expands empty", yaml: "mcp-addr: 127.0.0.1:3001\nmcp-auth-token: $LITESTREAM_UNSET_MCP_TOKEN\n", wantErr: true},
		{name: "whitespace in token", yaml: "mcp-addr: 127.0.0.1:3001\nmcp-auth-token: \"bad token\"\n", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := ParseConfigNoLog(strings.NewReader(test.yaml), true)
			if (err != nil) != test.wantErr {
				t.Fatalf("ParseConfigNoLog() err=%v, wantErr=%v", err, test.wantErr)
			}
		})
	}
}

func TestMCPServerNonLoopbackPolicy(t *testing.T) {
	tests := []struct {
		name    string
		addr    string
		opts    MCPOptions
		wantErr bool
	}{
		{name: "loopback without auth allowed", addr: "127.0.0.1:0", wantErr: false},
		{name: "wildcard IPv4 without auth rejected", addr: "0.0.0.0:0", wantErr: true},
		{name: "empty host without auth rejected", addr: ":0", wantErr: true},
		{name: "wildcard IPv4 with auth allowed", addr: "0.0.0.0:0", opts: MCPOptions{AuthToken: "secret"}, wantErr: false},
		{name: "wildcard IPv4 with explicit opt-in allowed", addr: "0.0.0.0:0", opts: MCPOptions{AllowUnauthenticatedRemote: true}, wantErr: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, err := NewMCPWithOptions(t.Context(), test.opts)
			if err != nil {
				t.Fatal(err)
			}
			err = server.Start(test.addr)
			if err == nil {
				t.Cleanup(func() {
					if closeErr := server.Close(); closeErr != nil {
						t.Error(closeErr)
					}
				})
			}
			if (err != nil) != test.wantErr {
				t.Fatalf("Start(%q) err=%v, wantErr=%v", test.addr, err, test.wantErr)
			}
		})
	}
}

func TestMCPServerRequestCancellation(t *testing.T) {
	handlerStarted := make(chan struct{})
	handlerCanceled := make(chan error, 1)

	server, err := NewMCP(t.Context(), "/etc/litestream.yml")
	if err != nil {
		t.Fatal(err)
	}
	mcp.AddTool(server.mcpServer, &mcp.Tool{Name: "wait"}, func(ctx context.Context, _ *mcp.CallToolRequest, _ map[string]any) (*mcp.CallToolResult, map[string]any, error) {
		close(handlerStarted)
		<-ctx.Done()
		handlerCanceled <- context.Cause(ctx)
		return nil, nil, context.Cause(ctx)
	})

	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "wait",
			"arguments": map[string]any{},
			"_meta": map[string]any{
				mcp.MetaKeyProtocolVersion:    "2026-07-28",
				mcp.MetaKeyClientInfo:         map[string]any{"name": "test-client", "version": "v1.0.0"},
				mcp.MetaKeyClientCapabilities: map[string]any{},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	testCtx, cancelTest := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelTest()
	requestCtx, cancelRequest := context.WithCancel(testCtx)
	defer cancelRequest()

	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, httpServer.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	request.Header.Set("Mcp-Protocol-Version", "2026-07-28")
	request.Header.Set("Mcp-Method", "tools/call")
	request.Header.Set("Mcp-Name", "wait")

	requestDone := make(chan error, 1)
	go func() {
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			requestDone <- err
			return
		}
		_, readErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		requestDone <- errors.Join(readErr, closeErr)
	}()

	select {
	case <-handlerStarted:
	case <-testCtx.Done():
		t.Fatalf("handler did not start: %v", context.Cause(testCtx))
	}
	cancelRequest()

	select {
	case err := <-handlerCanceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler cancellation=%v, want context canceled", err)
		}
	case <-testCtx.Done():
		t.Fatalf("handler context was not canceled: %v", context.Cause(testCtx))
	}

	select {
	case err := <-requestDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("request error=%v, want context canceled", err)
		}
	case <-testCtx.Done():
		t.Fatalf("request did not finish: %v", context.Cause(testCtx))
	}
}

func TestMCPRecoveryMiddleware(t *testing.T) {
	server, err := NewMCP(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	var panicked bool
	mcp.AddTool(server.mcpServer, &mcp.Tool{Name: "flaky"}, func(context.Context, *mcp.CallToolRequest, map[string]any) (*mcp.CallToolResult, map[string]any, error) {
		if !panicked {
			panicked = true
			panic("boom")
		}
		return textResult("recovered"), map[string]any{"ok": true}, nil
	})

	clientTransport, serverTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.mcpServer.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = serverSession.Close() })

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "v1.0.0"}, nil)
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })

	if _, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "flaky", Arguments: map[string]any{}}); err == nil || !strings.Contains(err.Error(), "internal server error") {
		t.Fatalf("expected generic internal server error, got %v", err)
	}

	res := callMCPTool(t, session, "flaky", map[string]any{})
	if got := textContent(t, res); got != "recovered" {
		t.Fatalf("subsequent call text=%q, want recovered", got)
	}
}

func TestMCPServerLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	server, err := NewMCP(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
	})
	other, err := NewMCP(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Start(server.httpServer.Addr); err == nil {
		t.Fatal("expected bind error")
	}
	cancel()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-server.errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("MCP server did not stop")
	}
	listener, err := net.Listen("tcp", server.httpServer.Addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func newMCPTestSession(t *testing.T, opts MCPOptions) *mcp.ClientSession {
	t.Helper()

	server, err := NewMCPWithOptions(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	clientTransport, serverTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.mcpServer.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := serverSession.Close(); err != nil {
			t.Error(err)
		}
	})

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "v1.0.0"}, nil)
	clientSession, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := clientSession.Close(); err != nil {
			t.Error(err)
		}
	})
	return clientSession
}

func callMCPTool(t *testing.T, session *mcp.ClientSession, name string, arguments map[string]any) *mcp.CallToolResult {
	t.Helper()

	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: arguments})
	if err != nil {
		t.Fatal(err)
	}
	if result.IsError {
		t.Fatalf("unexpected tool error: %#v", result.Content)
	}
	return result
}

func callMCPToolError(t *testing.T, session *mcp.ClientSession, name string, arguments map[string]any, want string) {
	t.Helper()

	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: arguments})
	if err != nil {
		if strings.Contains(err.Error(), want) {
			return
		}
		t.Fatalf("unexpected RPC error %v, want substring %q", err, want)
	}
	if !result.IsError {
		t.Fatalf("tool succeeded: %#v", result.Content)
	}
	if got := textContent(t, result); !strings.Contains(got, want) {
		t.Fatalf("tool error does not contain %q: %q", want, got)
	}
}

func mustMarshalMCPInitialize(t *testing.T) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-11-25",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "test-client", "version": "v1.0.0"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func postMCPRequest(t *testing.T, endpoint, method, protocolVersion string, params map[string]any, headers map[string]string) (map[string]any, http.Header) {
	t.Helper()

	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	if protocolVersion != "" {
		request.Header.Set("Mcp-Protocol-Version", protocolVersion)
		request.Header.Set("Mcp-Method", method)
	}
	for k, v := range headers {
		request.Header.Set(k, v)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(response.Body)
	closeErr := response.Body.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("MCP response status=%d, want %d: %s", response.StatusCode, http.StatusOK, data)
	}

	payload := bytes.TrimSpace(data)
	for line := range bytes.Lines(data) {
		if value, ok := bytes.CutPrefix(line, []byte("data: ")); ok {
			payload = bytes.TrimSpace(value)
			break
		}
	}
	var object map[string]any
	if err := json.Unmarshal(payload, &object); err != nil {
		t.Fatalf("decode MCP response %q: %v", data, err)
	}
	if rpcError := object["error"]; rpcError != nil {
		t.Fatalf("MCP response error=%v", rpcError)
	}
	return object, response.Header
}

func jsonObject(t *testing.T, value any) map[string]any {
	t.Helper()

	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(data, &object); err != nil {
		t.Fatal(err)
	}
	return object
}

func schemaProperties(t *testing.T, schema map[string]any) map[string]any {
	t.Helper()

	value, ok := schema["properties"]
	if !ok {
		return map[string]any{}
	}
	properties, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("schema properties type=%T, want map[string]any", value)
	}
	return properties
}

func schemaRequired(schema map[string]any) []string {
	values, ok := schema["required"].([]any)
	if !ok {
		return nil
	}
	required := make([]string, 0, len(values))
	for _, value := range values {
		required = append(required, value.(string))
	}
	slices.Sort(required)
	return required
}

func textContent(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()

	if len(result.Content) != 1 {
		t.Fatalf("content length=%d, want 1", len(result.Content))
	}
	content, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("content type=%T, want *mcp.TextContent", result.Content[0])
	}
	return content.Text
}

func setVersion(t *testing.T, version string) {
	t.Helper()

	previous := Version
	Version = version
	t.Cleanup(func() { Version = previous })
}

func TestMCPRemotePolicyInProcess(t *testing.T) {
	dbPath, replicaDir, configPath := setupMCPFixture(t, "policy.db")
	allowedDir := t.TempDir()
	outsideDir := t.TempDir()

	// Pinned config with AllowedRestoreDir set.
	session := newMCPTestSession(t, MCPOptions{
		ConfigPath:        configPath,
		AuthToken:         "secret-token",
		AllowedRestoreDir: allowedDir,
	})
	callMCPToolError(t, session, "litestream_ltx", map[string]any{"path": testingutil.FileURL(replicaDir)}, "replica URLs are not permitted")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": testingutil.FileURL(replicaDir), "output": filepath.Join(allowedDir, "ok.db")}, "replica URLs are not permitted")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": dbPath, "output": filepath.Join(outsideDir, "bad.db")}, "outside allowed restore directory")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": dbPath}, "outside allowed restore directory")

	// Approved restore inside AllowedRestoreDir succeeds.
	okOut := filepath.Join(allowedDir, "restored.db")
	callMCPTool(t, session, "litestream_restore", map[string]any{"path": dbPath, "output": okOut})
	if _, err := os.Stat(okOut); err != nil {
		t.Fatalf("expected restored file at %s: %v", okOut, err)
	}

	// Pinned config with unset AllowedRestoreDir fails closed on restore.
	unconfigured := newMCPTestSession(t, MCPOptions{
		ConfigPath: configPath,
		AuthToken:  "secret-token",
	})
	callMCPToolError(t, unconfigured, "litestream_restore", map[string]any{"path": dbPath, "output": filepath.Join(allowedDir, "denied.db")}, "mcp-allowed-restore-dir")
	callMCPToolError(t, unconfigured, "litestream_restore", map[string]any{"path": dbPath}, "mcp-allowed-restore-dir")
}
