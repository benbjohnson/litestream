package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPHelperProcess(t *testing.T) {
	if os.Getenv("LITESTREAM_MCP_HELPER") != "1" {
		return
	}
	args := os.Args
	idx := slices.Index(args, "--")
	if idx < 0 {
		os.Exit(2)
	}
	cmdArgs := args[idx+1:]
	if failCmd := os.Getenv("LITESTREAM_MCP_HELPER_FAIL"); failCmd != "" && len(cmdArgs) > 0 && cmdArgs[0] == failCmd {
		fmt.Fprintf(os.Stderr, "failure from %s\n", cmdArgs[0])
		os.Exit(1)
	}
	if len(cmdArgs) > 0 && cmdArgs[0] == "databases" && os.Getenv("LITESTREAM_MCP_HELPER_DB_TABLE") == "1" {
		fmt.Println("path\treplica")
		fmt.Println("/data/db\ts3://bucket/db")
		os.Exit(0)
	}
	for _, arg := range cmdArgs {
		fmt.Printf("<%s>", arg)
	}
	fmt.Println()
	os.Exit(0)
}

type recordedMCPExec struct {
	mu          sync.Mutex
	invocations [][]string
	failCmd     string
	dbTable     bool
}

func (r *recordedMCPExec) command(ctx context.Context, _ string, args ...string) *exec.Cmd {
	r.mu.Lock()
	r.invocations = append(r.invocations, slices.Clone(args))
	failCmd := r.failCmd
	dbTable := r.dbTable
	r.mu.Unlock()

	helperArgs := append([]string{"-test.run=^TestMCPHelperProcess$", "--"}, args...)
	cmd := exec.CommandContext(ctx, os.Args[0], helperArgs...)
	env := append(os.Environ(), "LITESTREAM_MCP_HELPER=1")
	if failCmd != "" {
		env = append(env, "LITESTREAM_MCP_HELPER_FAIL="+failCmd)
	}
	if dbTable {
		env = append(env, "LITESTREAM_MCP_HELPER_DB_TABLE=1")
	}
	cmd.Env = env
	return cmd
}

func (r *recordedMCPExec) calls() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]string, len(r.invocations))
	copy(out, r.invocations)
	return out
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
	if initializeResult == nil {
		t.Fatal("initialize result is nil")
	}
	if initializeResult.ServerInfo == nil {
		t.Fatal("server info is nil")
	}
	if got, want := initializeResult.ServerInfo.Name, "Litestream MCP Server"; got != want {
		t.Fatalf("server name=%q, want %q", got, want)
	}
	if got := initializeResult.ServerInfo.Version; got != version {
		t.Fatalf("server version=%q, want %q", got, version)
	}
	if initializeResult.Capabilities == nil {
		t.Fatal("server capabilities are nil")
	}
	capabilities := jsonObject(t, initializeResult.Capabilities)
	if _, ok := capabilities["logging"]; ok {
		t.Error("logging capability is present")
	}
	if initializeResult.Capabilities.Tools == nil {
		t.Fatal("tools capability is nil")
	}
	if initializeResult.Capabilities.Tools.ListChanged {
		t.Error("tools listChanged=true, want false")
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
				"o":                 "string",
				"output":            "string",
				"parallelism":       "string",
				"path":              "string",
				"timestamp":         "string",
				"txid":              "string",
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
		for name, property := range properties {
			propertyObject := jsonObject(t, property)
			if propertyObject["description"] == "" {
				t.Errorf("%s input property %s has no description", tool.Name, name)
			}
			if got, want := propertyObject["type"], test.properties[name]; got != want {
				t.Errorf("%s input property %s type=%v, want %s", tool.Name, name, got, want)
			}
		}
		if got := schemaRequired(inputSchema); !reflect.DeepEqual(got, test.required) {
			t.Errorf("%s required properties=%v, want %v", tool.Name, got, test.required)
		}

		outputSchema := jsonObject(t, tool.OutputSchema)
		outputProperties := schemaProperties(t, outputSchema)
		if got := slices.Sorted(maps.Keys(outputProperties)); !reflect.DeepEqual(got, []string{"text"}) {
			t.Errorf("%s output properties=%v, want [text]", tool.Name, got)
		}
	}

	meta := map[string]any{
		mcp.MetaKeyProtocolVersion:    "2026-07-28",
		mcp.MetaKeyClientInfo:         map[string]any{"name": "test-client", "version": "v1.0.0"},
		mcp.MetaKeyClientCapabilities: map[string]any{},
	}
	rawResponse, _ := postMCPRequest(t, httpServer.URL, "tools/list", "2026-07-28", map[string]any{"_meta": meta}, nil)
	rawResult, ok := rawResponse["result"].(map[string]any)
	if !ok {
		t.Fatalf("raw tools/list result=%T, want map[string]any", rawResponse["result"])
	}
	assertMCPResultCaching(t, rawResult, "public")

	discoverResponse, _ := postMCPRequest(t, httpServer.URL, "server/discover", "2026-07-28", map[string]any{"_meta": meta}, nil)
	discoverResult, ok := discoverResponse["result"].(map[string]any)
	if !ok {
		t.Fatalf("raw server/discover result=%T, want map[string]any", discoverResponse["result"])
	}
	assertMCPResultCaching(t, discoverResult, "public")

	callResult, err := session.CallTool(t.Context(), &mcp.CallToolParams{
		Name:      "litestream_version",
		Arguments: map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if callResult.IsError {
		t.Fatalf("version tool error: %#v", callResult.Content)
	}
	if got, want := callResult.StructuredContent, map[string]any{"text": version + "\n"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("version structured content=%v, want %v", got, want)
	}
	if got, want := textContent(t, callResult), version+"\n"; got != want {
		t.Fatalf("version text content=%q, want %q", got, want)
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
		{
			name:        "missing authorization header",
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: "Bearer",
		},
		{
			name:        "malformed authorization header",
			authHeaders: []string{"Basic dXNlcjpwYXNz"},
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: "Bearer",
		},
		{
			name:        "wrong bearer token",
			authHeaders: []string{"Bearer wrong-token"},
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: "invalid_token",
		},
		{
			name:        "duplicate authorization headers",
			authHeaders: []string{"Bearer " + token, "Bearer " + token},
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: "Bearer",
		},
		{
			name:       "foreign origin rejected before auth challenge",
			origin:     "https://evil.example.com",
			wantStatus: http.StatusForbidden,
		},
		{
			name:        "valid bearer token",
			authHeaders: []string{"Bearer " + token},
			wantStatus:  http.StatusOK,
		},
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

	// Verify authenticated catalog advertises private cache scope.
	meta := map[string]any{
		mcp.MetaKeyProtocolVersion:    "2026-07-28",
		mcp.MetaKeyClientInfo:         map[string]any{"name": "test-client", "version": "v1.0.0"},
		mcp.MetaKeyClientCapabilities: map[string]any{},
	}
	rawResponse, _ := postMCPRequest(t, httpServer.URL, "tools/list", "2026-07-28", map[string]any{"_meta": meta}, map[string]string{
		"Authorization": "Bearer " + token,
	})
	rawResult, ok := rawResponse["result"].(map[string]any)
	if !ok {
		t.Fatalf("raw tools/list result=%T, want map[string]any", rawResponse["result"])
	}
	assertMCPResultCaching(t, rawResult, "private")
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
			_, err := ParseConfig(strings.NewReader(test.yaml), true)
			if (err != nil) != test.wantErr {
				t.Fatalf("ParseConfig() err=%v, wantErr=%v", err, test.wantErr)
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

func TestMCPToolsOmitEmptyConfig(t *testing.T) {
	tests := []struct {
		name        string
		arguments   map[string]any
		invocations [][]string
	}{
		{name: "litestream_databases", invocations: [][]string{{"databases"}}},
		{name: "litestream_info", invocations: [][]string{{"databases"}}},
		{name: "litestream_restore", arguments: map[string]any{"path": "/tmp/db"}, invocations: [][]string{{"restore", "--", "/tmp/db"}}},
		{name: "litestream_ltx", arguments: map[string]any{"path": "/tmp/db"}, invocations: [][]string{{"ltx", "--", "/tmp/db"}}},
		{name: "litestream_status", invocations: [][]string{{"status"}}},
		{name: "litestream_reset", arguments: map[string]any{"path": "/tmp/db"}, invocations: [][]string{{"reset", "--", "/tmp/db"}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rec := &recordedMCPExec{}
			session := newMCPTestSession(t, MCPOptions{ConfigPath: "", execCommand: rec.command})
			callMCPTool(t, session, test.name, test.arguments)
			if got := rec.calls(); !reflect.DeepEqual(got, test.invocations) {
				t.Fatalf("invocations=%q, want %q", got, test.invocations)
			}
		})
	}
}

func TestMCPToolsEmptyConfigPreservesServerDefault(t *testing.T) {
	tests := []struct {
		name      string
		arguments map[string]any
		want      []string
	}{
		{name: "litestream_databases", arguments: map[string]any{"config": ""}, want: []string{"databases", "-config", "/default/litestream.yml"}},
		{name: "litestream_restore", arguments: map[string]any{"path": "/tmp/db", "config": ""}, want: []string{"restore", "-config", "/default/litestream.yml", "--", "/tmp/db"}},
		{name: "litestream_ltx", arguments: map[string]any{"path": "/tmp/db", "config": ""}, want: []string{"ltx", "-config", "/default/litestream.yml", "--", "/tmp/db"}},
		{name: "litestream_status", arguments: map[string]any{"config": ""}, want: []string{"status", "-config", "/default/litestream.yml"}},
		{name: "litestream_reset", arguments: map[string]any{"path": "/tmp/db", "config": ""}, want: []string{"reset", "-config", "/default/litestream.yml", "--", "/tmp/db"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rec := &recordedMCPExec{}
			session := newMCPTestSession(t, MCPOptions{ConfigPath: "/default/litestream.yml", execCommand: rec.command})
			callMCPTool(t, session, test.name, test.arguments)
			if got := rec.calls(); !reflect.DeepEqual(got, [][]string{test.want}) {
				t.Fatalf("invocations=%q, want %q", got, [][]string{test.want})
			}
		})
	}
}

func TestRestoreToolArguments(t *testing.T) {
	tests := []struct {
		name       string
		configPath string
		arguments  map[string]any
		want       []string
	}{
		{
			name:       "all optional arguments",
			configPath: "/default.yml",
			arguments: map[string]any{
				"path":              "/tmp/db",
				"output":            "/tmp/restored.db",
				"config":            "/custom.yml",
				"txid":              "0000000000000001",
				"timestamp":         "2026-07-16T12:00:00Z",
				"parallelism":       "4",
				"if_db_not_exists":  true,
				"if_replica_exists": true,
			},
			want: []string{
				"restore",
				"-o", "/tmp/restored.db",
				"-config", "/custom.yml",
				"-txid", "0000000000000001",
				"-timestamp", "2026-07-16T12:00:00Z",
				"-parallelism", "4",
				"-if-db-not-exists",
				"-if-replica-exists",
				"--", "/tmp/db",
			},
		},
		{
			name:       "configured database path defaults output",
			configPath: "/default.yml",
			arguments:  map[string]any{"path": "/tmp/db"},
			want:       []string{"restore", "-config", "/default.yml", "--", "/tmp/db"},
		},
		{
			name:       "replica URL omits config",
			configPath: "/default.yml",
			arguments: map[string]any{
				"path":   "s3://bucket/db",
				"output": "/tmp/restored.db",
				"config": "/custom.yml",
			},
			want: []string{"restore", "-o", "/tmp/restored.db", "--", "s3://bucket/db"},
		},
		{
			name:      "legacy output alias",
			arguments: map[string]any{"path": "/tmp/db", "o": "/tmp/restored.db"},
			want:      []string{"restore", "-o", "/tmp/restored.db", "--", "/tmp/db"},
		},
		{
			name:      "canonical output takes precedence",
			arguments: map[string]any{"path": "/tmp/db", "output": "/tmp/canonical.db", "o": "/tmp/legacy.db"},
			want:      []string{"restore", "-o", "/tmp/canonical.db", "--", "/tmp/db"},
		},
		{
			name:      "empty canonical output falls back to alias",
			arguments: map[string]any{"path": "/tmp/db", "output": "", "o": "/tmp/legacy.db"},
			want:      []string{"restore", "-o", "/tmp/legacy.db", "--", "/tmp/db"},
		},
		{
			name:      "boolean false omitted",
			arguments: map[string]any{"path": "/tmp/db", "if_db_not_exists": false, "if_replica_exists": false},
			want:      []string{"restore", "--", "/tmp/db"},
		},
		{
			name:      "leading dash path separated by double dash",
			arguments: map[string]any{"path": "-force"},
			want:      []string{"restore", "--", "-force"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rec := &recordedMCPExec{}
			session := newMCPTestSession(t, MCPOptions{ConfigPath: test.configPath, execCommand: rec.command})
			callMCPTool(t, session, "litestream_restore", test.arguments)
			if got := rec.calls(); !reflect.DeepEqual(got, [][]string{test.want}) {
				t.Fatalf("invocations=%q, want %q", got, [][]string{test.want})
			}
		})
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
				rec := &recordedMCPExec{}
				session := newMCPTestSession(t, MCPOptions{execCommand: rec.command})
				callMCPToolError(t, session, tool, test.arguments, "path")
				if calls := rec.calls(); len(calls) != 0 {
					t.Fatalf("expected no invocations, got %q", calls)
				}
			})
		}
	}
}

func TestRestoreToolRejectsInvalidAlias(t *testing.T) {
	for _, value := range []any{true, 42, nil} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			rec := &recordedMCPExec{}
			session := newMCPTestSession(t, MCPOptions{execCommand: rec.command})
			callMCPToolError(t, session, "litestream_restore", map[string]any{"path": "/tmp/db", "o": value}, "o")
			if calls := rec.calls(); len(calls) != 0 {
				t.Fatalf("expected no invocations, got %q", calls)
			}
		})
	}
}

func TestInfoToolUsesRunningVersionAndPropagatesErrors(t *testing.T) {
	const version = "v1.2.3-running"
	setVersion(t, version)

	rec := &recordedMCPExec{dbTable: true}
	session := newMCPTestSession(t, MCPOptions{ConfigPath: "/default.yml", execCommand: rec.command})

	result := callMCPTool(t, session, "litestream_info", map[string]any{"config": "/custom.yml"})
	got := textContent(t, result)
	for _, want := range []string{
		"Version Information:\n" + version + "\n",
		"Current Config Path:\n/custom.yml",
		"Database: /data/db",
		"<ltx><-config></custom.yml><--></data/db>",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("info output missing %q: %q", want, got)
		}
	}

	rec.mu.Lock()
	rec.failCmd = "ltx"
	rec.mu.Unlock()
	partialRes := callMCPTool(t, session, "litestream_info", map[string]any{"config": "/custom.yml"})
	partialText := textContent(t, partialRes)
	for _, want := range []string{version, "Database: /data/db", "failure from ltx"} {
		if !strings.Contains(partialText, want) {
			t.Errorf("partial info output missing %q: %q", want, partialText)
		}
	}
}

func TestMCPRemotePolicyEnforcement(t *testing.T) {
	allowedDir := t.TempDir()
	outsideDir := t.TempDir()
	rec := &recordedMCPExec{}
	session := newMCPTestSession(t, MCPOptions{
		ConfigPath:        "/pinned.yml",
		AuthToken:         "secret-token",
		AllowedRestoreDir: allowedDir,
		execCommand:       rec.command,
	})

	callMCPToolError(t, session, "litestream_databases", map[string]any{"config": "/other.yml"}, "pinned")
	callMCPToolError(t, session, "litestream_ltx", map[string]any{"path": "s3://bucket/db"}, "replica URLs are not permitted")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": "s3://bucket/db", "output": allowedDir + "/ok.db"}, "replica URLs are not permitted")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": "/tmp/db", "output": outsideDir + "/bad.db"}, "outside allowed restore directory")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": "/tmp/db", "o": outsideDir + "/bad.db"}, "outside allowed restore directory")
	callMCPToolError(t, session, "litestream_restore", map[string]any{"path": outsideDir + "/implicit.db"}, "outside allowed restore directory")
	if calls := rec.calls(); len(calls) != 0 {
		t.Fatalf("denied calls should not invoke commands, got %v", calls)
	}

	callMCPTool(t, session, "litestream_restore", map[string]any{"path": "/tmp/db", "output": allowedDir + "/ok.db"})
	if len(rec.calls()) != 1 {
		t.Fatalf("expected approved restore to run once, got %v", rec.calls())
	}

	// Pinned config with no AllowedRestoreDir must fail closed on restore.
	unconfiguredRec := &recordedMCPExec{}
	unconfiguredSession := newMCPTestSession(t, MCPOptions{
		ConfigPath:  "/pinned.yml",
		AuthToken:   "secret-token",
		execCommand: unconfiguredRec.command,
	})
	callMCPToolError(t, unconfiguredSession, "litestream_restore", map[string]any{"path": "/tmp/db", "output": allowedDir + "/ok.db"}, "mcp-allowed-restore-dir")
	callMCPToolError(t, unconfiguredSession, "litestream_restore", map[string]any{"path": "/tmp/db"}, "mcp-allowed-restore-dir")
	if calls := unconfiguredRec.calls(); len(calls) != 0 {
		t.Fatalf("denied calls with unset allowed dir should not invoke commands, got %v", calls)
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

	// Verify server continues serving subsequent requests after panic recovery.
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
	// Double close must be safe and idempotent.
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
