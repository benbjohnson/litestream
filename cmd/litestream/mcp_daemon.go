package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/benbjohnson/litestream"
)

const (
	defaultDaemonTimeoutSeconds = 30
	maxDaemonTimeoutSeconds     = 300
	maxDaemonResponseBytes      = 4 << 20 // 4 MiB
)

func registerDaemonTools(mcpServer *mcp.Server, opts MCPOptions) {
	if opts.SocketPath == "" || runtime.GOOS == "windows" {
		return
	}

	client := newDaemonIPCClient(opts.SocketPath)

	listTool, listHandler := newDaemonListTool(client)
	mcp.AddTool(mcpServer, listTool, listHandler)
	infoTool, infoHandler := newDaemonInfoTool(client)
	mcp.AddTool(mcpServer, infoTool, infoHandler)

	if !opts.AllowDaemonMutations {
		return
	}

	syncTool, syncHandler := newDaemonSyncTool(client, opts)
	mcp.AddTool(mcpServer, syncTool, syncHandler)
	startTool, startHandler := newDaemonStartTool(client, opts)
	mcp.AddTool(mcpServer, startTool, startHandler)
	stopTool, stopHandler := newDaemonStopTool(client, opts)
	mcp.AddTool(mcpServer, stopTool, stopHandler)
	if !opts.PinConfig {
		registerTool, registerHandler := newDaemonRegisterTool(client, opts)
		mcp.AddTool(mcpServer, registerTool, registerHandler)
	}
	unregisterTool, unregisterHandler := newDaemonUnregisterTool(client, opts)
	mcp.AddTool(mcpServer, unregisterTool, unregisterHandler)
}

type daemonIPCClient struct {
	socketPath string
	httpClient *http.Client
}

func newDaemonIPCClient(socketPath string) *daemonIPCClient {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			if runtime.GOOS == "windows" {
				return nil, errors.New("daemon control socket is not supported on Windows")
			}
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &daemonIPCClient{
		socketPath: socketPath,
		httpClient: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (c *daemonIPCClient) close() {
	if t, ok := c.httpClient.Transport.(*http.Transport); ok {
		t.CloseIdleConnections()
	}
}

func (c *daemonIPCClient) do(ctx context.Context, method, path string, reqBody any, timeout time.Duration, out any) error {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var bodyReader io.Reader
	if reqBody != nil {
		data, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("encode daemon request: %w", err)
		}
		bodyReader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(reqCtx, method, "http://litestream"+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("daemon control socket %q: %w", c.socketPath, err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxDaemonResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read daemon response: %w", err)
	}
	if len(data) > maxDaemonResponseBytes {
		return fmt.Errorf("daemon response exceeded %d bytes", maxDaemonResponseBytes)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errResp litestream.ErrorResponse
		if json.Unmarshal(data, &errResp) == nil && errResp.Error != "" {
			return fmt.Errorf("daemon error (%d): %s", resp.StatusCode, errResp.Error)
		}
		return fmt.Errorf("daemon error (%d): %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}

	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("decode daemon response: %w", err)
		}
	}
	return nil
}

func normalizeDaemonTimeout(seconds *int) (int, time.Duration, error) {
	sec := 0
	if seconds != nil {
		sec = *seconds
	}
	if sec < 0 {
		return 0, 0, fmt.Errorf("timeout must be non-negative, got %d", sec)
	}
	if sec == 0 {
		sec = defaultDaemonTimeoutSeconds
	} else if sec > maxDaemonTimeoutSeconds {
		sec = maxDaemonTimeoutSeconds
	}
	return sec, time.Duration(sec) * time.Second, nil
}

func requireDaemonMutationsAllowed(opts MCPOptions) error {
	if !opts.AllowDaemonMutations {
		return errors.New("daemon mutations are disabled (enable mcp-allow-daemon-mutations or -allow-daemon-mutations)")
	}
	return nil
}

type daemonListInput struct{}

func newDaemonListTool(client *daemonIPCClient) (*mcp.Tool, mcp.ToolHandlerFor[daemonListInput, litestream.ListResponse]) {
	tool := &mcp.Tool{
		Name:        "litestream_daemon_list",
		Description: "List databases managed by the running Litestream daemon via its control socket.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)},
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, _ daemonListInput) (*mcp.CallToolResult, litestream.ListResponse, error) {
		_, timeout, _ := normalizeDaemonTimeout(nil)
		var resp litestream.ListResponse
		if err := client.do(ctx, http.MethodGet, "/list", nil, timeout, &resp); err != nil {
			return nil, litestream.ListResponse{}, err
		}
		if resp.Databases == nil {
			resp.Databases = []litestream.DatabaseSummary{}
		}
		var buf strings.Builder
		fmt.Fprintf(&buf, "Managed databases: %d\n", len(resp.Databases))
		for _, db := range resp.Databases {
			fmt.Fprintf(&buf, "  %s (%s)\n", db.Path, db.Status)
		}
		return textResult(buf.String()), resp, nil
	}
}

type daemonInfoInput struct{}

func newDaemonInfoTool(client *daemonIPCClient) (*mcp.Tool, mcp.ToolHandlerFor[daemonInfoInput, litestream.InfoResponse]) {
	tool := &mcp.Tool{
		Name:        "litestream_daemon_info",
		Description: "Return version, PID, uptime, and database count for the running Litestream daemon.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)},
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, _ daemonInfoInput) (*mcp.CallToolResult, litestream.InfoResponse, error) {
		_, timeout, _ := normalizeDaemonTimeout(nil)
		var resp litestream.InfoResponse
		if err := client.do(ctx, http.MethodGet, "/info", nil, timeout, &resp); err != nil {
			return nil, litestream.InfoResponse{}, err
		}
		text := fmt.Sprintf("Litestream daemon %s (pid=%d, uptime=%ds, databases=%d)\n",
			resp.Version, resp.PID, resp.UptimeSeconds, resp.DatabaseCount)
		return textResult(text), resp, nil
	}
}

type daemonSyncInput struct {
	Path    string `json:"path" jsonschema:"Path of the managed database to sync."`
	Wait    *bool  `json:"wait,omitempty" jsonschema:"Wait for remote replication to complete. Optional."`
	Timeout *int   `json:"timeout,omitempty" jsonschema:"Timeout in seconds (max 300). Optional."`
}

func newDaemonSyncTool(client *daemonIPCClient, opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[daemonSyncInput, litestream.SyncResponse]) {
	inputSchema := nonNullableInputSchema[daemonSyncInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_daemon_sync",
		Description: "Trigger an immediate sync for a managed database on the running Litestream daemon.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(false), OpenWorldHint: new(true)},
		InputSchema: inputSchema,
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input daemonSyncInput) (*mcp.CallToolResult, litestream.SyncResponse, error) {
		if err := requireDaemonMutationsAllowed(opts); err != nil {
			return nil, litestream.SyncResponse{}, err
		}
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, litestream.SyncResponse{}, err
		}
		timeoutSec, timeoutDur, err := normalizeDaemonTimeout(input.Timeout)
		if err != nil {
			return nil, litestream.SyncResponse{}, err
		}
		req := litestream.SyncRequest{
			Path:    input.Path,
			Wait:    input.Wait != nil && *input.Wait,
			Timeout: timeoutSec,
		}
		var resp litestream.SyncResponse
		if err := client.do(ctx, http.MethodPost, "/sync", req, timeoutDur, &resp); err != nil {
			return nil, litestream.SyncResponse{}, err
		}
		text := fmt.Sprintf("Synced %s (status=%s, txid=%d, replicated_txid=%d)\n",
			resp.Path, resp.Status, resp.TXID, resp.ReplicatedTXID)
		return textResult(text), resp, nil
	}
}

type daemonStartStopInput struct {
	Path    string `json:"path" jsonschema:"Path of the managed database."`
	Timeout *int   `json:"timeout,omitempty" jsonschema:"Timeout in seconds (max 300). Optional."`
}

func newDaemonStartTool(client *daemonIPCClient, opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[daemonStartStopInput, litestream.StartResponse]) {
	inputSchema := nonNullableInputSchema[daemonStartStopInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_daemon_start",
		Description: "Start replication for a stopped database on the running Litestream daemon.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(false), OpenWorldHint: new(false)},
		InputSchema: inputSchema,
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input daemonStartStopInput) (*mcp.CallToolResult, litestream.StartResponse, error) {
		if err := requireDaemonMutationsAllowed(opts); err != nil {
			return nil, litestream.StartResponse{}, err
		}
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, litestream.StartResponse{}, err
		}
		timeoutSec, timeoutDur, err := normalizeDaemonTimeout(input.Timeout)
		if err != nil {
			return nil, litestream.StartResponse{}, err
		}
		var resp litestream.StartResponse
		if err := client.do(ctx, http.MethodPost, "/start", litestream.StartRequest{Path: input.Path, Timeout: timeoutSec}, timeoutDur, &resp); err != nil {
			return nil, litestream.StartResponse{}, err
		}
		text := fmt.Sprintf("Started %s (status=%s, txid=%d)\n", resp.Path, resp.Status, resp.TXID)
		return textResult(text), resp, nil
	}
}

func newDaemonStopTool(client *daemonIPCClient, opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[daemonStartStopInput, litestream.StopResponse]) {
	inputSchema := nonNullableInputSchema[daemonStartStopInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_daemon_stop",
		Description: "Stop replication for a managed database on the running Litestream daemon.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true), OpenWorldHint: new(false)},
		InputSchema: inputSchema,
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input daemonStartStopInput) (*mcp.CallToolResult, litestream.StopResponse, error) {
		if err := requireDaemonMutationsAllowed(opts); err != nil {
			return nil, litestream.StopResponse{}, err
		}
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, litestream.StopResponse{}, err
		}
		timeoutSec, timeoutDur, err := normalizeDaemonTimeout(input.Timeout)
		if err != nil {
			return nil, litestream.StopResponse{}, err
		}
		var resp litestream.StopResponse
		if err := client.do(ctx, http.MethodPost, "/stop", litestream.StopRequest{Path: input.Path, Timeout: timeoutSec}, timeoutDur, &resp); err != nil {
			return nil, litestream.StopResponse{}, err
		}
		text := fmt.Sprintf("Stopped %s (status=%s, txid=%d)\n", resp.Path, resp.Status, resp.TXID)
		return textResult(text), resp, nil
	}
}

type daemonRegisterInput struct {
	Path       string `json:"path" jsonschema:"Database file path to register."`
	ReplicaURL string `json:"replica_url" jsonschema:"Replica URL for the registered database."`
}

func newDaemonRegisterTool(client *daemonIPCClient, opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[daemonRegisterInput, litestream.RegisterDatabaseResponse]) {
	inputSchema := nonNullableInputSchema[daemonRegisterInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	requireNonEmptySchemaString(inputSchema, "replica_url")
	tool := &mcp.Tool{
		Name:        "litestream_daemon_register",
		Description: "Dynamically register a database and replica URL with the running Litestream daemon.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(false), OpenWorldHint: new(true)},
		InputSchema: inputSchema,
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input daemonRegisterInput) (*mcp.CallToolResult, litestream.RegisterDatabaseResponse, error) {
		if err := requireDaemonMutationsAllowed(opts); err != nil {
			return nil, litestream.RegisterDatabaseResponse{}, err
		}
		if opts.PinConfig {
			return nil, litestream.RegisterDatabaseResponse{}, errors.New("litestream_daemon_register is not permitted when MCP config is pinned")
		}
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, litestream.RegisterDatabaseResponse{}, err
		}
		if strings.TrimSpace(input.ReplicaURL) == "" {
			return nil, litestream.RegisterDatabaseResponse{}, errors.New("replica_url must not be empty")
		}
		_, timeoutDur, _ := normalizeDaemonTimeout(nil)
		var resp litestream.RegisterDatabaseResponse
		req := litestream.RegisterDatabaseRequest{Path: input.Path, ReplicaURL: input.ReplicaURL}
		if err := client.do(ctx, http.MethodPost, "/register", req, timeoutDur, &resp); err != nil {
			return nil, litestream.RegisterDatabaseResponse{}, err
		}
		text := fmt.Sprintf("Registered %s (status=%s)\n", resp.Path, resp.Status)
		return textResult(text), resp, nil
	}
}

func newDaemonUnregisterTool(client *daemonIPCClient, opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[daemonStartStopInput, litestream.UnregisterDatabaseResponse]) {
	inputSchema := nonNullableInputSchema[daemonStartStopInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_daemon_unregister",
		Description: "Unregister a database from the running Litestream daemon.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true), OpenWorldHint: new(false)},
		InputSchema: inputSchema,
	}
	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input daemonStartStopInput) (*mcp.CallToolResult, litestream.UnregisterDatabaseResponse, error) {
		if err := requireDaemonMutationsAllowed(opts); err != nil {
			return nil, litestream.UnregisterDatabaseResponse{}, err
		}
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, litestream.UnregisterDatabaseResponse{}, err
		}
		timeoutSec, timeoutDur, err := normalizeDaemonTimeout(input.Timeout)
		if err != nil {
			return nil, litestream.UnregisterDatabaseResponse{}, err
		}
		var resp litestream.UnregisterDatabaseResponse
		req := litestream.UnregisterDatabaseRequest{Path: input.Path, Timeout: timeoutSec}
		if err := client.do(ctx, http.MethodPost, "/unregister", req, timeoutDur, &resp); err != nil {
			return nil, litestream.UnregisterDatabaseResponse{}, err
		}
		text := fmt.Sprintf("Unregistered %s (status=%s, txid=%d)\n", resp.Path, resp.Status, resp.TXID)
		return textResult(text), resp, nil
	}
}
