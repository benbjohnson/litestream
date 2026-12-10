package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/MadAppGang/httplog"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/benbjohnson/litestream"
)

const mcpCatalogCacheTTL = 5 * time.Minute

// MCPOptions configures an MCPServer instance.
type MCPOptions struct {
	ConfigPath                 string
	AuthToken                  string
	AllowUnauthenticatedRemote bool
	AllowedOrigins             []string
	// PinConfig prevents tool callers from overriding ConfigPath per request.
	// Automatically enabled when AuthToken or AllowUnauthenticatedRemote is set.
	PinConfig bool
	// AllowedRestoreDir restricts restore output paths to this directory tree when set.
	AllowedRestoreDir string

	// execCommand overrides exec.CommandContext for tests.
	execCommand func(ctx context.Context, name string, args ...string) *exec.Cmd
}

type MCPServer struct {
	ctx        context.Context
	opts       MCPOptions
	mux        *http.ServeMux
	mcpServer  *mcp.Server
	httpServer *http.Server
	httpCancel context.CancelFunc
	errCh      chan error
	httpDone   chan struct{}
	httpErr    error
	closeOnce  sync.Once
	closeErr   error
}

func NewMCP(ctx context.Context, configPath string) (*MCPServer, error) {
	return NewMCPWithOptions(ctx, MCPOptions{ConfigPath: configPath})
}

func NewMCPWithOptions(ctx context.Context, opts MCPOptions) (*MCPServer, error) {
	if opts.AuthToken != "" {
		if err := validateMCPAuthToken(opts.AuthToken); err != nil {
			return nil, fmt.Errorf("invalid MCP auth token: %w", err)
		}
	}
	if opts.AuthToken != "" || opts.AllowUnauthenticatedRemote {
		opts.PinConfig = true
	}
	if opts.execCommand == nil {
		bin := "litestream"
		if exe, err := os.Executable(); err == nil && exe != "" {
			bin = exe
		}
		opts.execCommand = func(ctx context.Context, name string, args ...string) *exec.Cmd {
			if name == "litestream" {
				name = bin
			}
			return exec.CommandContext(ctx, name, args...)
		}
	}

	s := &MCPServer{
		ctx:  ctx,
		opts: opts,
	}

	cacheScope := "public"
	if opts.AuthToken != "" {
		cacheScope = "private"
	}

	mcpServer := mcp.NewServer(
		&mcp.Implementation{Name: "Litestream MCP Server", Version: Version},
		&mcp.ServerOptions{
			Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
			SetCacheable: func(_ context.Context, _ mcp.Request, c *mcp.Cacheable) {
				c.TTLMs = int(mcpCatalogCacheTTL / time.Millisecond)
				c.CacheScope = cacheScope
			},
		},
	)
	s.mcpServer = mcpServer
	mcpServer.AddReceivingMiddleware(recoveryMiddleware)

	infoTool, infoHandler := newInfoTool(opts)
	mcp.AddTool(mcpServer, infoTool, infoHandler)
	databasesTool, databasesHandler := newDatabasesTool(opts)
	mcp.AddTool(mcpServer, databasesTool, databasesHandler)
	restoreTool, restoreHandler := newRestoreTool(opts)
	mcp.AddTool(mcpServer, restoreTool, restoreHandler)
	ltxTool, ltxHandler := newLTXTool(opts)
	mcp.AddTool(mcpServer, ltxTool, ltxHandler)
	versionTool, versionHandler := VersionTool()
	mcp.AddTool(mcpServer, versionTool, versionHandler)
	statusTool, statusHandler := newStatusTool(opts)
	mcp.AddTool(mcpServer, statusTool, statusHandler)
	resetTool, resetHandler := newResetTool(opts)
	mcp.AddTool(mcpServer, resetTool, resetHandler)

	handler, err := newMCPHandler(mcpServer, opts)
	if err != nil {
		return nil, err
	}
	s.mux = http.NewServeMux()
	s.mux.Handle("/", handler)
	return s, nil
}

func newMCPHandler(mcpServer *mcp.Server, opts MCPOptions) (http.Handler, error) {
	var handler http.Handler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return mcpServer
	}, &mcp.StreamableHTTPOptions{
		Stateless:                    true,
		PropagateRequestCancellation: true,
	})

	if opts.AuthToken != "" {
		handler = newBearerAuthMiddleware(opts.AuthToken)(handler)
	}

	originMiddleware, err := newOriginProtectionMiddleware(opts.AllowedOrigins)
	if err != nil {
		return nil, err
	}
	handler = originMiddleware(handler)
	return httplog.Logger(handler), nil
}

func newOriginProtectionMiddleware(allowedOrigins []string) (func(http.Handler) http.Handler, error) {
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, raw := range allowedOrigins {
		norm, ok := normalizeOrigin(raw)
		if !ok {
			return nil, fmt.Errorf("invalid allowed origin %q", raw)
		}
		allowed[norm] = struct{}{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origins := r.Header.Values("Origin")
			if len(origins) > 1 {
				http.Error(w, "multiple Origin headers are not allowed", http.StatusForbidden)
				return
			}
			if len(origins) == 1 {
				norm, ok := normalizeOrigin(origins[0])
				if !ok {
					http.Error(w, "invalid Origin header", http.StatusForbidden)
					return
				}
				// Validate the exact scheme+host origin independently of Sec-Fetch-Site
				// metadata so conflicting fetch headers or scheme mismatches cannot bypass.
				if _, trusted := allowed[norm]; !trusted && norm != requestOrigin(r) {
					http.Error(w, "cross-origin request rejected", http.StatusForbidden)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}, nil
}

func normalizeOrigin(raw string) (string, bool) {
	if raw == "" || strings.EqualFold(raw, "null") {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", false
	}
	if u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return "", false
	}
	return scheme + "://" + strings.ToLower(u.Host), true
}

func requestOrigin(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + strings.ToLower(r.Host)
}

func newBearerAuthMiddleware(expectedToken string) func(http.Handler) http.Handler {
	expectedDigest := sha256.Sum256([]byte(expectedToken))
	verifier := func(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
		actualDigest := sha256.Sum256([]byte(token))
		if subtle.ConstantTimeCompare(actualDigest[:], expectedDigest[:]) != 1 {
			return nil, auth.ErrInvalidToken
		}
		return &auth.TokenInfo{}, nil
	}
	requireBearer := auth.RequireBearerToken(verifier, &auth.RequireBearerTokenOptions{
		AllowMissingExpiration: true,
	})

	return func(next http.Handler) http.Handler {
		authed := requireBearer(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if len(r.Header.Values("Authorization")) > 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "multiple Authorization headers are not allowed", http.StatusUnauthorized)
				return
			}
			bw := &bearerChallengeWriter{ResponseWriter: w}
			authed.ServeHTTP(bw, r)
		})
	}
}

type bearerChallengeWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *bearerChallengeWriter) WriteHeader(statusCode int) {
	if !w.wroteHeader {
		w.wroteHeader = true
		if statusCode == http.StatusUnauthorized && w.Header().Get("WWW-Authenticate") == "" {
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
	}
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *bearerChallengeWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *bearerChallengeWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *bearerChallengeWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func validateMCPAuthToken(token string) error {
	if token == "" {
		return errors.New("token must not be empty")
	}
	for _, r := range token {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return errors.New("token must not contain whitespace or control characters")
		}
	}
	return nil
}

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s *MCPServer) Start(addr string) error {
	if !isLoopbackAddr(addr) && s.opts.AuthToken == "" && !s.opts.AllowUnauthenticatedRemote {
		return fmt.Errorf("refusing to bind MCP HTTP server to non-loopback address %q without mcp-auth-token (set mcp-auth-token or mcp-allow-unauthenticated-remote for trusted-proxy deployments)", addr)
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen for MCP HTTP server: %w", err)
	}
	s.httpServer = s.newHTTPServer(s.ctx, listener.Addr().String())
	s.errCh = make(chan error, 1)
	s.httpDone = make(chan struct{})
	go func() {
		s.httpErr = s.runHTTP(s.ctx, listener)
		s.errCh <- s.httpErr
		close(s.httpDone)
	}()
	return nil
}

func (s *MCPServer) runHTTP(ctx context.Context, listener net.Listener) error {
	defer s.httpCancel()
	errCh := make(chan error, 1)
	go func() {
		slog.Info("Starting MCP Streamable HTTP server", "addr", listener.Addr().String())
		errCh <- s.httpServer.Serve(listener)
	}()

	select {
	case <-ctx.Done():
		if err := s.shutdownHTTP(); err != nil {
			shutdownErr := fmt.Errorf("close MCP HTTP server: %w", err)
			if err := s.httpServer.Close(); err != nil {
				shutdownErr = errors.Join(shutdownErr, fmt.Errorf("force close MCP HTTP server: %w", err))
			}
			if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
				shutdownErr = errors.Join(shutdownErr, fmt.Errorf("serve MCP HTTP server: %w", err))
			}
			return shutdownErr
		}
		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve MCP HTTP server: %w", err)
		}
		return nil
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve MCP HTTP server: %w", err)
		}
		return nil
	}
}

func (s *MCPServer) newHTTPServer(ctx context.Context, addr string) *http.Server {
	httpCtx, cancel := context.WithCancel(ctx)
	s.httpCancel = cancel
	return &http.Server{
		Addr:    addr,
		Handler: s.mux,
		BaseContext: func(net.Listener) context.Context {
			return httpCtx
		},
		ReadHeaderTimeout: 30 * time.Second,
	}
}

func (s *MCPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Close attempts to gracefully shutdown the server.
func (s *MCPServer) Close() error {
	if s.httpServer == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		err := s.shutdownHTTP()
		if s.httpDone != nil {
			if err != nil {
				err = errors.Join(err, s.httpServer.Close())
			}
			<-s.httpDone
			err = errors.Join(err, s.httpErr)
		}
		s.closeErr = err
	})
	return s.closeErr
}

func (s *MCPServer) shutdownHTTP() error {
	if s.httpServer == nil {
		return nil
	}
	if s.httpCancel != nil {
		s.httpCancel()
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), 10*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}

func resolveMCPConfig(opts MCPOptions, override *string) (string, error) {
	if override != nil && *override != "" {
		if opts.PinConfig && *override != opts.ConfigPath {
			return "", errors.New("config override is not permitted when MCP config is pinned")
		}
		return *override, nil
	}
	return opts.ConfigPath, nil
}

func validateSourcePath(opts MCPOptions, path string) error {
	if opts.PinConfig && litestream.IsURL(path) {
		return errors.New("replica URLs are not permitted when MCP config is pinned")
	}
	return nil
}

func validateRestoreDestination(opts MCPOptions, sourcePath, outputPath string) error {
	effectiveOutput := outputPath
	if effectiveOutput == "" && !litestream.IsURL(sourcePath) {
		effectiveOutput = sourcePath
	}
	if opts.PinConfig && opts.AllowedRestoreDir == "" {
		return errors.New("restore is not permitted when MCP config is pinned unless mcp-allowed-restore-dir is configured")
	}
	if opts.AllowedRestoreDir == "" {
		return nil
	}
	if effectiveOutput == "" {
		return errors.New("restore output path is required")
	}
	allowedRoot, err := evalCanonicalPath(opts.AllowedRestoreDir)
	if err != nil {
		return fmt.Errorf("resolve allowed restore directory: %w", err)
	}
	target, err := evalCanonicalPath(effectiveOutput)
	if err != nil {
		return fmt.Errorf("resolve restore output path: %w", err)
	}
	rel, err := filepath.Rel(allowedRoot, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("restore output path %q is outside allowed restore directory %q", effectiveOutput, opts.AllowedRestoreDir)
	}
	return nil
}

func evalCanonicalPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	// Walk up to the nearest existing ancestor to resolve symlinked parent dirs.
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{resolved}, tail...)
			return filepath.Join(parts...), nil
		}
	}
}

func validateRequiredPath(path string) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("path must not be empty")
	}
	return nil
}

type databasesInput struct {
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
}

type databasesOutput struct {
	Text string `json:"text" jsonschema:"Databases and replicas from the Litestream config file."`
}

func DatabasesTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[databasesInput, databasesOutput]) {
	return newDatabasesTool(MCPOptions{ConfigPath: configPath, execCommand: exec.CommandContext})
}

func newDatabasesTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[databasesInput, databasesOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_databases",
		Description: "List databases and their replicas as defined in the Litestream config file. The default path is /etc/litestream.yml but is not required.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: nonNullableInputSchema[databasesInput](),
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input databasesInput) (*mcp.CallToolResult, databasesOutput, error) {
		args := []string{"databases"}
		config, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, databasesOutput{}, err
		}
		if config != "" {
			args = append(args, "-config", config)
		}
		cmd := opts.execCommand(ctx, "litestream", args...)
		output, err := cmd.CombinedOutput()
		if err != nil {
			return nil, databasesOutput{}, commandError(output, err)
		}
		text := string(output)
		return textResult(text), databasesOutput{Text: text}, nil
	}
}

type infoInput struct {
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
}

type infoOutput struct {
	Text string `json:"text" jsonschema:"Comprehensive Litestream status report."`
}

func InfoTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[infoInput, infoOutput]) {
	return newInfoTool(MCPOptions{ConfigPath: configPath, execCommand: exec.CommandContext})
}

func newInfoTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[infoInput, infoOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_info",
		Description: "Get a comprehensive summary of Litestream's current status including databases, LTX files, and version information.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: nonNullableInputSchema[infoInput](),
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input infoInput) (*mcp.CallToolResult, infoOutput, error) {
		var summary strings.Builder
		summary.WriteString("=== Litestream Status Report ===\n\n")

		summary.WriteString("Version Information:\n")
		summary.WriteString(Version)
		summary.WriteString("\n\n")

		args := []string{"databases"}
		config, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, infoOutput{}, err
		}
		summary.WriteString("Current Config Path:\n")
		summary.WriteString(config + "\n\n")

		if config != "" {
			args = append(args, "-config", config)
		}
		dbCmd := opts.execCommand(ctx, "litestream", args...)
		dbOutput, err := dbCmd.CombinedOutput()
		if err != nil {
			return nil, infoOutput{}, fmt.Errorf("get databases info: %w", commandError(dbOutput, err))
		}

		summary.WriteString("Databases:\n")
		summary.WriteString(string(dbOutput))
		summary.WriteString("\n")

		var dbPaths []string
		var jsonDBs []DatabaseInfo
		if json.Unmarshal(dbOutput, &jsonDBs) == nil {
			for _, d := range jsonDBs {
				if d.Path != "" {
					dbPaths = append(dbPaths, d.Path)
				}
			}
		} else {
			scanner := bufio.NewScanner(strings.NewReader(string(dbOutput)))
			scanner.Scan()
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if line == "" {
					continue
				}
				if tabIdx := strings.IndexByte(line, '\t'); tabIdx > 0 {
					dbPaths = append(dbPaths, strings.TrimSpace(line[:tabIdx]))
				} else if fields := strings.Fields(line); len(fields) > 0 {
					dbPaths = append(dbPaths, fields[0])
				}
			}
			if err := scanner.Err(); err != nil {
				return nil, infoOutput{}, fmt.Errorf("scan databases info: %w", err)
			}
		}

		summary.WriteString("LTX Files:\n")
		for _, dbPath := range dbPaths {
			if ctx.Err() != nil {
				return nil, infoOutput{}, ctx.Err()
			}
			ltxArgs := []string{"ltx"}
			if config != "" {
				ltxArgs = append(ltxArgs, "-config", config)
			}
			ltxArgs = append(ltxArgs, "--", dbPath)
			ltxCmd := opts.execCommand(ctx, "litestream", ltxArgs...)
			ltxOutput, err := ltxCmd.CombinedOutput()
			summary.WriteString("Database: " + dbPath + "\n")
			if err != nil {
				fmt.Fprintf(&summary, "Error: %v\n\n", commandError(ltxOutput, err))
				continue
			}
			summary.WriteString(string(ltxOutput))
			summary.WriteString("\n")
		}

		text := summary.String()
		return textResult(text), infoOutput{Text: text}, nil
	}
}

type restoreInput struct {
	Path            string  `json:"path" jsonschema:"Database path or replica URL."`
	Output          *string `json:"output,omitempty" jsonschema:"Output path for the restored database. Required for replica URLs; optional for configured databases, where it defaults to the database path."`
	LegacyOutput    *string `json:"o,omitempty" jsonschema:"Deprecated alias for output. Use output instead. Optional."`
	Config          *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
	TXID            *string `json:"txid,omitempty" jsonschema:"Restore up to a specific transaction ID. Optional."`
	Timestamp       *string `json:"timestamp,omitempty" jsonschema:"Restore to a specific point-in-time (RFC3339). Optional."`
	Parallelism     *string `json:"parallelism,omitempty" jsonschema:"Deprecated. Accepted for compatibility but has no effect in 0.5.x. Logs a warning when set. Optional."`
	IfDBNotExists   *bool   `json:"if_db_not_exists,omitempty" jsonschema:"Skip restore if the database already exists. Optional."`
	IfReplicaExists *bool   `json:"if_replica_exists,omitempty" jsonschema:"Skip restore if no backups are found. Optional."`
}

type restoreOutput struct {
	Text string `json:"text" jsonschema:"Restore command output."`
}

func RestoreTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[restoreInput, restoreOutput]) {
	return newRestoreTool(MCPOptions{ConfigPath: configPath, execCommand: exec.CommandContext})
}

func newRestoreTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[restoreInput, restoreOutput]) {
	inputSchema := nonNullableInputSchema[restoreInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_restore",
		Description: "Restore a database from a Litestream replica.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true)},
		InputSchema: inputSchema,
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input restoreInput) (*mcp.CallToolResult, restoreOutput, error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, restoreOutput{}, err
		}
		if err := validateSourcePath(opts, input.Path); err != nil {
			return nil, restoreOutput{}, err
		}

		args := []string{"restore"}
		outputPath := resolveRestoreOutputPath(input)
		if err := validateRestoreDestination(opts, input.Path, outputPath); err != nil {
			return nil, restoreOutput{}, err
		}
		if outputPath != "" {
			args = append(args, "-o", outputPath)
		}

		if !litestream.IsURL(input.Path) {
			config, err := resolveMCPConfig(opts, input.Config)
			if err != nil {
				return nil, restoreOutput{}, err
			}
			if config != "" {
				args = append(args, "-config", config)
			}
		}

		if input.TXID != nil && *input.TXID != "" {
			args = append(args, "-txid", *input.TXID)
		}
		if input.Timestamp != nil && *input.Timestamp != "" {
			args = append(args, "-timestamp", *input.Timestamp)
		}
		if input.Parallelism != nil && *input.Parallelism != "" {
			args = append(args, "-parallelism", *input.Parallelism)
		}
		if input.IfDBNotExists != nil && *input.IfDBNotExists {
			args = append(args, "-if-db-not-exists")
		}
		if input.IfReplicaExists != nil && *input.IfReplicaExists {
			args = append(args, "-if-replica-exists")
		}
		args = append(args, "--", input.Path)

		cmd := opts.execCommand(ctx, "litestream", args...)
		output, err := cmd.CombinedOutput()
		if err != nil {
			return nil, restoreOutput{}, commandError(output, err)
		}
		text := string(output)
		return textResult(text), restoreOutput{Text: text}, nil
	}
}

func resolveRestoreOutputPath(input restoreInput) string {
	if input.Output != nil && *input.Output != "" {
		return *input.Output
	}
	if input.LegacyOutput != nil && *input.LegacyOutput != "" {
		return *input.LegacyOutput
	}
	return ""
}

type versionInput struct{}

type versionOutput struct {
	Text string `json:"text" jsonschema:"Running Litestream instance version."`
}

func VersionTool() (*mcp.Tool, mcp.ToolHandlerFor[versionInput, versionOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_version",
		Description: "Print the running Litestream instance's version.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)},
	}

	return tool, func(context.Context, *mcp.CallToolRequest, versionInput) (*mcp.CallToolResult, versionOutput, error) {
		text := Version + "\n"
		return textResult(text), versionOutput{Text: text}, nil
	}
}

type ltxInput struct {
	Path   string  `json:"path" jsonschema:"Database path or replica URL."`
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional, ignored for replica URLs."`
}

type ltxOutput struct {
	Text string `json:"text" jsonschema:"LTX files for the database or replica URL."`
}

func LTXTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[ltxInput, ltxOutput]) {
	return newLTXTool(MCPOptions{ConfigPath: configPath, execCommand: exec.CommandContext})
}

func newLTXTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[ltxInput, ltxOutput]) {
	inputSchema := nonNullableInputSchema[ltxInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_ltx",
		Description: "List all LTX files for a database or replica URL.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: inputSchema,
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input ltxInput) (*mcp.CallToolResult, ltxOutput, error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, ltxOutput{}, err
		}
		if err := validateSourcePath(opts, input.Path); err != nil {
			return nil, ltxOutput{}, err
		}

		args := []string{"ltx"}
		if !litestream.IsURL(input.Path) {
			config, err := resolveMCPConfig(opts, input.Config)
			if err != nil {
				return nil, ltxOutput{}, err
			}
			if config != "" {
				args = append(args, "-config", config)
			}
		}
		args = append(args, "--", input.Path)

		cmd := opts.execCommand(ctx, "litestream", args...)
		output, err := cmd.CombinedOutput()
		if err != nil {
			return nil, ltxOutput{}, commandError(output, err)
		}
		text := string(output)
		return textResult(text), ltxOutput{Text: text}, nil
	}
}

type statusInput struct {
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
	Path   *string `json:"path,omitempty" jsonschema:"Filter to a specific database path. Optional."`
}

type statusOutput struct {
	Text string `json:"text" jsonschema:"Litestream replication status."`
}

func StatusTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[statusInput, statusOutput]) {
	return newStatusTool(MCPOptions{ConfigPath: configPath, execCommand: exec.CommandContext})
}

func newStatusTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[statusInput, statusOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_status",
		Description: "Display replication status including database path, status, local transaction ID, and WAL size.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: nonNullableInputSchema[statusInput](),
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input statusInput) (*mcp.CallToolResult, statusOutput, error) {
		args := []string{"status"}
		config, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, statusOutput{}, err
		}
		if config != "" {
			args = append(args, "-config", config)
		}
		if input.Path != nil && *input.Path != "" {
			args = append(args, "--", *input.Path)
		}
		cmd := opts.execCommand(ctx, "litestream", args...)
		output, err := cmd.CombinedOutput()
		if err != nil {
			return nil, statusOutput{}, commandError(output, err)
		}
		text := string(output)
		return textResult(text), statusOutput{Text: text}, nil
	}
}

type resetInput struct {
	Path   string  `json:"path" jsonschema:"Database path to reset."`
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
}

type resetOutput struct {
	Text string `json:"text" jsonschema:"Reset command output."`
}

func ResetTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[resetInput, resetOutput]) {
	return newResetTool(MCPOptions{ConfigPath: configPath, execCommand: exec.CommandContext})
}

func newResetTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[resetInput, resetOutput]) {
	inputSchema := nonNullableInputSchema[resetInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_reset",
		Description: "Clear local Litestream state for a database. Removes local LTX files, forcing fresh snapshot on next sync. Database file is not modified.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true)},
		InputSchema: inputSchema,
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input resetInput) (*mcp.CallToolResult, resetOutput, error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, resetOutput{}, err
		}

		args := []string{"reset"}
		config, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, resetOutput{}, err
		}
		if config != "" {
			args = append(args, "-config", config)
		}
		args = append(args, "--", input.Path)

		cmd := opts.execCommand(ctx, "litestream", args...)
		output, err := cmd.CombinedOutput()
		if err != nil {
			return nil, resetOutput{}, commandError(output, err)
		}
		text := string(output)
		return textResult(text), resetOutput{Text: text}, nil
	}
}

func textResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}
}

func commandError(output []byte, err error) error {
	if message := strings.TrimSpace(string(output)); message != "" {
		return fmt.Errorf("%s: %w", message, err)
	}
	return err
}

func nonNullableInputSchema[Input any]() *jsonschema.Schema {
	schema, err := jsonschema.For[Input](nil)
	if err != nil {
		panic(fmt.Sprintf("infer input schema: %v", err))
	}
	for _, property := range schema.Properties {
		property.Types = slices.DeleteFunc(property.Types, func(value string) bool { return value == "null" })
		if len(property.Types) == 1 {
			property.Type = property.Types[0]
			property.Types = nil
		}
	}
	return schema
}

func requireNonEmptySchemaString(schema *jsonschema.Schema, name string) {
	if prop, ok := schema.Properties[name]; ok {
		prop.MinLength = new(1)
	}
}

func recoveryMiddleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, request mcp.Request) (result mcp.Result, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				slog.Error("panic recovered in MCP handler", "method", method, "panic", recovered)
				result = nil
				err = errors.New("internal server error")
			}
		}()
		return next(ctx, method, request)
	}
}
