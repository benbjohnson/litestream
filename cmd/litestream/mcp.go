package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/MadAppGang/httplog"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

const (
	mcpCatalogCacheTTL = 5 * time.Minute
	maxMCPLTXFiles     = 1000
)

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
	// ExpandEnv controls whether environment variables are expanded when MCP
	// loads configuration files. Nil defaults to true.
	ExpandEnv *bool
	// DisableOfflineReset rejects litestream_reset when the MCP server cannot
	// verify exclusive database ownership (e.g. standalone mode).
	DisableOfflineReset bool

	// SocketPath pins the Unix control socket used by daemon control tools.
	// When empty, daemon control tools are not registered.
	SocketPath string

	// AllowDaemonMutations enables mutating daemon control tools (sync, start,
	// stop, register, unregister). Defaults to false (read-only list/info only).
	AllowDaemonMutations bool

	// ManagedDBPaths returns database paths currently managed by an active
	// Litestream daemon in this process. When set, MCP refuses to restore over
	// or reset an actively managed database.
	ManagedDBPaths func() []string

	// WithUnmanagedDB, when set, runs fn exclusively against concurrent store
	// registration if canonicalPath is not managed by the active store.
	WithUnmanagedDB func(canonicalPath string, fn func() error) error
}

type MCPServer struct {
	ctx          context.Context
	opts         MCPOptions
	mux          *http.ServeMux
	mcpServer    *mcp.Server
	httpServer   *http.Server
	httpCancel   context.CancelFunc
	errCh        chan error
	httpDone     chan struct{}
	httpErr      error
	closeOnce    sync.Once
	closeErr     error
	restoreLocks *pathAdmission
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

	s := &MCPServer{
		ctx:          ctx,
		opts:         opts,
		restoreLocks: newPathAdmission(),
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
	restoreTool, restoreHandler := newRestoreTool(opts, s.restoreLocks)
	mcp.AddTool(mcpServer, restoreTool, restoreHandler)
	restorePlanTool, restorePlanHandler := newRestorePlanTool(opts)
	mcp.AddTool(mcpServer, restorePlanTool, restorePlanHandler)
	ltxTool, ltxHandler := newLTXTool(opts)
	mcp.AddTool(mcpServer, ltxTool, ltxHandler)
	versionTool, versionHandler := VersionTool()
	mcp.AddTool(mcpServer, versionTool, versionHandler)
	statusTool, statusHandler := newStatusTool(opts)
	mcp.AddTool(mcpServer, statusTool, statusHandler)
	resetTool, resetHandler := newResetTool(opts)
	mcp.AddTool(mcpServer, resetTool, resetHandler)
	registerDaemonTools(mcpServer, opts)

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

// pathAdmission provides bounded, cancelable, ref-counted mutual exclusion per
// canonical filesystem path so map entries are reclaimed when idle.
type pathAdmission struct {
	mu      sync.Mutex
	entries map[string]*pathAdmissionEntry
}

type pathAdmissionEntry struct {
	sem  chan struct{}
	refs int
}

func newPathAdmission() *pathAdmission {
	return &pathAdmission{entries: make(map[string]*pathAdmissionEntry)}
}

func (p *pathAdmission) acquire(ctx context.Context, path string) (func(), error) {
	key, err := evalCanonicalPath(path)
	if err != nil {
		key = filepath.Clean(path)
	}

	p.mu.Lock()
	entry, ok := p.entries[key]
	if !ok {
		entry = &pathAdmissionEntry{sem: make(chan struct{}, 1)}
		p.entries[key] = entry
	}
	entry.refs++
	p.mu.Unlock()

	releaseRef := func() {
		p.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(p.entries, key)
		}
		p.mu.Unlock()
	}

	select {
	case entry.sem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-entry.sem
			releaseRef()
			return nil, err
		}
		return func() {
			<-entry.sem
			releaseRef()
		}, nil
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}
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

func canonicalPathOrClean(p string) string {
	if resolved, err := evalCanonicalPath(p); err == nil {
		return resolved
	}
	return filepath.Clean(p)
}

func isManagedDBPath(opts MCPOptions, targetPath string) bool {
	if opts.ManagedDBPaths == nil {
		return false
	}
	target, err := evalCanonicalPath(targetPath)
	if err != nil {
		target = filepath.Clean(targetPath)
	}
	for _, managed := range opts.ManagedDBPaths() {
		m, err := evalCanonicalPath(managed)
		if err != nil {
			m = filepath.Clean(managed)
		}
		if m == target {
			return true
		}
	}
	return false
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

func closeReplicaClient(c litestream.ReplicaClient) error {
	if c == nil {
		return nil
	}
	if closer, ok := c.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func closeDBReplicaClients(dbs []*litestream.DB) error {
	var err error
	for _, db := range dbs {
		if db != nil && db.Replica != nil {
			err = errors.Join(err, closeReplicaClient(db.Replica.Client))
		}
	}
	return err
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

func validateRequiredPath(path string) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("path must not be empty")
	}
	return nil
}

func (o MCPOptions) expandEnv() bool {
	if o.ExpandEnv == nil {
		return true
	}
	return *o.ExpandEnv
}

func loadConfiguredDBs(configPath string, expandEnv bool) (Config, []*litestream.DB, error) {
	cfg, err := ReadConfigNoLog(configPath, expandEnv)
	if err != nil {
		return cfg, nil, err
	}
	dbs := make([]*litestream.DB, 0, len(cfg.DBs))
	for _, dbConfig := range cfg.DBs {
		expanded, err := newDBsFromConfig(dbConfig)
		if err != nil {
			return cfg, nil, errors.Join(err, closeDBReplicaClients(dbs))
		}
		dbs = append(dbs, expanded...)
	}
	return cfg, dbs, nil
}

func listReplicaLTXFiles(ctx context.Context, client litestream.ReplicaClient, level, limit int) ([]LTXFileInfo, bool, error) {
	itr, err := client.LTXFiles(ctx, level, 0, false)
	if err != nil {
		return nil, false, err
	}
	files := make([]LTXFileInfo, 0)
	truncated := false
	for itr.Next() {
		if err := ctx.Err(); err != nil {
			_ = itr.Close()
			return nil, false, err
		}
		if limit > 0 && len(files) >= limit {
			truncated = true
			break
		}
		info := itr.Item()
		files = append(files, LTXFileInfo{
			Level:     level,
			MinTXID:   info.MinTXID.String(),
			MaxTXID:   info.MaxTXID.String(),
			Size:      info.Size,
			Timestamp: info.CreatedAt.Format(time.RFC3339),
		})
	}
	if err := itr.Close(); err != nil {
		return nil, false, err
	}
	return files, truncated, nil
}

type databasesInput struct {
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
}

type databasesOutput struct {
	Databases []DatabaseInfo `json:"databases" jsonschema:"Databases and replicas configured in Litestream."`
}

func DatabasesTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[databasesInput, databasesOutput]) {
	return newDatabasesTool(MCPOptions{ConfigPath: configPath})
}

func newDatabasesTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[databasesInput, databasesOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_databases",
		Description: "List databases and their replicas as defined in the Litestream config file. The default path is /etc/litestream.yml but is not required.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: nonNullableInputSchema[databasesInput](),
	}

	return tool, func(_ context.Context, _ *mcp.CallToolRequest, input databasesInput) (_ *mcp.CallToolResult, _ databasesOutput, retErr error) {
		configPath, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, databasesOutput{}, err
		}
		_, dbs, err := loadConfiguredDBs(configPath, opts.expandEnv())
		if err != nil {
			return nil, databasesOutput{}, err
		}
		defer func() {
			retErr = errors.Join(retErr, closeDBReplicaClients(dbs))
		}()

		databases := make([]DatabaseInfo, 0, len(dbs))
		for _, db := range dbs {
			replicaType := ""
			if db.Replica != nil && db.Replica.Client != nil {
				replicaType = db.Replica.Client.Type()
			}
			databases = append(databases, DatabaseInfo{
				Path:    db.Path(),
				Replica: replicaType,
			})
		}

		var buf strings.Builder
		w := tabwriter.NewWriter(&buf, 0, 8, 2, ' ', 0)
		fmt.Fprintln(w, "path\treplica")
		for _, db := range databases {
			fmt.Fprintf(w, "%s\t%s\n", db.Path, db.Replica)
		}
		_ = w.Flush()

		return textResult(buf.String()), databasesOutput{Databases: databases}, nil
	}
}

type infoInput struct {
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
}

type MCPInfoDatabase struct {
	Path      string        `json:"path" jsonschema:"Configured database path."`
	Replica   string        `json:"replica" jsonschema:"Replica backend type."`
	LTXFiles  []LTXFileInfo `json:"ltx_files" jsonschema:"LTX files at level 0 for this database (bounded)."`
	Truncated bool          `json:"truncated,omitempty" jsonschema:"Whether the LTX file list was truncated at the server limit."`
	Error     string        `json:"error,omitempty" jsonschema:"Error listing LTX files for this database, if any."`
}

type infoOutput struct {
	Version    string            `json:"version" jsonschema:"Running Litestream version."`
	ConfigPath string            `json:"config_path" jsonschema:"Resolved Litestream configuration path."`
	Databases  []MCPInfoDatabase `json:"databases" jsonschema:"Configured databases and their LTX files."`
}

func InfoTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[infoInput, infoOutput]) {
	return newInfoTool(MCPOptions{ConfigPath: configPath})
}

func newInfoTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[infoInput, infoOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_info",
		Description: "Get a comprehensive summary of Litestream's current status including databases, LTX files, and version information.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: nonNullableInputSchema[infoInput](),
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input infoInput) (_ *mcp.CallToolResult, _ infoOutput, retErr error) {
		configPath, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, infoOutput{}, err
		}
		resolvedConfigPath, _ := resolveConfigPath(configPath)
		_, dbs, err := loadConfiguredDBs(configPath, opts.expandEnv())
		if err != nil {
			return nil, infoOutput{}, fmt.Errorf("load databases info: %w", err)
		}
		defer func() {
			retErr = errors.Join(retErr, closeDBReplicaClients(dbs))
		}()

		var summary strings.Builder
		summary.WriteString("=== Litestream Status Report ===\n\n")
		summary.WriteString("Version Information:\n")
		summary.WriteString(Version + "\n\n")
		summary.WriteString("Current Config Path:\n")
		summary.WriteString(resolvedConfigPath + "\n\n")
		summary.WriteString("Databases:\n")

		dbInfos := make([]MCPInfoDatabase, 0, len(dbs))
		for _, db := range dbs {
			if err := ctx.Err(); err != nil {
				return nil, infoOutput{}, err
			}
			replicaType := ""
			var files []LTXFileInfo
			var truncated bool
			var ltxErr string
			if db.Replica != nil && db.Replica.Client != nil {
				replicaType = db.Replica.Client.Type()
				var err error
				files, truncated, err = listReplicaLTXFiles(ctx, db.Replica.Client, 0, maxMCPLTXFiles)
				if err != nil {
					if ctx.Err() != nil {
						return nil, infoOutput{}, ctx.Err()
					}
					ltxErr = err.Error()
					files = []LTXFileInfo{}
				}
			} else {
				files = []LTXFileInfo{}
			}
			dbInfos = append(dbInfos, MCPInfoDatabase{
				Path:      db.Path(),
				Replica:   replicaType,
				LTXFiles:  files,
				Truncated: truncated,
				Error:     ltxErr,
			})
			fmt.Fprintf(&summary, "  %s (%s): %d LTX files", db.Path(), replicaType, len(files))
			if truncated {
				summary.WriteString(" (truncated)")
			}
			if ltxErr != "" {
				fmt.Fprintf(&summary, " [error: %s]", ltxErr)
			}
			summary.WriteString("\n")
		}

		out := infoOutput{
			Version:    Version,
			ConfigPath: resolvedConfigPath,
			Databases:  dbInfos,
		}
		return textResult(summary.String()), out, nil
	}
}

type restoreInput struct {
	Path            string  `json:"path" jsonschema:"Database path or replica URL."`
	Output          *string `json:"output,omitempty" jsonschema:"Output path for the restored database. Required for replica URLs; optional for configured databases, where it defaults to the database path."`
	LegacyOutput    *string `json:"o,omitempty" jsonschema:"Deprecated alias for output. Use output instead. Optional."`
	Config          *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
	TXID            *string `json:"txid,omitempty" jsonschema:"Restore up to a specific transaction ID. Optional."`
	Timestamp       *string `json:"timestamp,omitempty" jsonschema:"Restore to a specific point-in-time (RFC3339). Optional."`
	Parallelism     *string `json:"parallelism,omitempty" jsonschema:"Deprecated. Accepted for compatibility but has no effect in 0.5.x. Optional."`
	IfDBNotExists   *bool   `json:"if_db_not_exists,omitempty" jsonschema:"Skip restore if the database already exists. Optional."`
	IfReplicaExists *bool   `json:"if_replica_exists,omitempty" jsonschema:"Skip restore if no backups are found. Optional."`
	IntegrityCheck  *string `json:"integrity_check,omitempty" jsonschema:"Post-restore SQLite integrity check mode: none, quick, or full. Defaults to none. Optional."`
}

type restoreOutput struct {
	DBPath         string `json:"db_path" jsonschema:"Target database file path."`
	Replica        string `json:"replica,omitempty" jsonschema:"Replica backend type."`
	TXID           string `json:"txid,omitempty" jsonschema:"Restored transaction ID, when known."`
	DurationMS     int64  `json:"duration_ms" jsonschema:"Restore duration in milliseconds."`
	IntegrityCheck string `json:"integrity_check,omitempty" jsonschema:"Post-restore integrity check mode."`
	Skipped        bool   `json:"skipped" jsonschema:"Whether the restore was skipped due to conditional flags."`
	SkipReason     string `json:"skip_reason,omitempty" jsonschema:"Reason restore was skipped (db_exists or no_backups)."`
}

func RestoreTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[restoreInput, restoreOutput]) {
	return newRestoreTool(MCPOptions{ConfigPath: configPath}, newPathAdmission())
}

func newRestoreTool(opts MCPOptions, locks *pathAdmission) (*mcp.Tool, mcp.ToolHandlerFor[restoreInput, restoreOutput]) {
	inputSchema := nonNullableInputSchema[restoreInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_restore",
		Description: "Restore a database from a Litestream replica.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true)},
		InputSchema: inputSchema,
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input restoreInput) (_ *mcp.CallToolResult, _ restoreOutput, retErr error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, restoreOutput{}, err
		}
		if err := validateSourcePath(opts, input.Path); err != nil {
			return nil, restoreOutput{}, err
		}

		opt := litestream.NewRestoreOptions()
		opt.OutputPath = resolveRestoreOutputPath(input)

		if input.TXID != nil && *input.TXID != "" {
			txid, err := ltx.ParseTXID(*input.TXID)
			if err != nil {
				return nil, restoreOutput{}, fmt.Errorf("invalid txid: %w", err)
			}
			opt.TXID = txid
		}
		if input.Timestamp != nil && *input.Timestamp != "" {
			ts, err := time.Parse(time.RFC3339, *input.Timestamp)
			if err != nil {
				return nil, restoreOutput{}, errors.New("invalid timestamp, must specify in RFC3339 format (e.g. 2000-01-01T00:00:00Z)")
			}
			opt.Timestamp = ts
		}
		if input.Parallelism != nil && *input.Parallelism != "" {
			p, err := strconv.Atoi(*input.Parallelism)
			if err != nil || p < 0 {
				return nil, restoreOutput{}, fmt.Errorf("invalid parallelism %q: must be a non-negative integer", *input.Parallelism)
			}
			opt.Parallelism = p
		}

		integrityCheckMode := "none"
		if input.IntegrityCheck != nil && *input.IntegrityCheck != "" {
			switch *input.IntegrityCheck {
			case "none":
				opt.IntegrityCheck = litestream.IntegrityCheckNone
				integrityCheckMode = "none"
			case "quick":
				opt.IntegrityCheck = litestream.IntegrityCheckQuick
				integrityCheckMode = "quick"
			case "full":
				opt.IntegrityCheck = litestream.IntegrityCheckFull
				integrityCheckMode = "full"
			default:
				return nil, restoreOutput{}, fmt.Errorf("invalid integrity_check %q: must be none, quick, or full", *input.IntegrityCheck)
			}
		}

		ifDBNotExists := input.IfDBNotExists != nil && *input.IfDBNotExists
		ifReplicaExists := input.IfReplicaExists != nil && *input.IfReplicaExists

		r, skipped, err := resolveRestoreReplica(ctx, opts, input.Path, input.Config, ifDBNotExists, true, &opt)
		if err != nil {
			return nil, restoreOutput{}, err
		}
		if r != nil {
			defer func() {
				if closeErr := closeReplicaClient(r.Client); closeErr != nil {
					retErr = errors.Join(retErr, fmt.Errorf("close replica client: %w", closeErr))
				}
			}()
		}

		if err := validateRestoreDestination(opts, input.Path, opt.OutputPath); err != nil {
			return nil, restoreOutput{}, err
		}

		if skipped {
			out := restoreOutput{
				DBPath:     opt.OutputPath,
				Skipped:    true,
				SkipReason: "db_exists",
			}
			return textResult(fmt.Sprintf("Database already exists at %s, skipping restore.\n", opt.OutputPath)), out, nil
		}

		unlock, err := locks.acquire(ctx, opt.OutputPath)
		if err != nil {
			return nil, restoreOutput{}, err
		}
		defer unlock()

		// Re-check cancellation and managed-DB ownership after admission and before touching output.
		if err := ctx.Err(); err != nil {
			return nil, restoreOutput{}, err
		}
		if isManagedDBPath(opts, opt.OutputPath) {
			return nil, restoreOutput{}, fmt.Errorf("refusing to restore over actively managed database %q", opt.OutputPath)
		}

		if ifDBNotExists {
			if _, statErr := os.Stat(opt.OutputPath); statErr == nil {
				out := restoreOutput{
					DBPath:     opt.OutputPath,
					Replica:    r.Client.Type(),
					Skipped:    true,
					SkipReason: "db_exists",
				}
				return textResult(fmt.Sprintf("Database already exists at %s, skipping restore.\n", opt.OutputPath)), out, nil
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return nil, restoreOutput{}, fmt.Errorf("cannot access output path: %w", statErr)
			}
		}

		restoreCmd := &RestoreCommand{}
		if err := restoreCmd.prepareOutputPath(opt.OutputPath, false, nil); err != nil {
			return nil, restoreOutput{}, err
		}

		res, err := restoreCmd.restore(ctx, r, opt, integrityCheckMode)
		if errors.Is(err, litestream.ErrTxNotAvailable) {
			if ifReplicaExists {
				out := restoreOutput{
					DBPath:     opt.OutputPath,
					Replica:    r.Client.Type(),
					Skipped:    true,
					SkipReason: "no_backups",
				}
				return textResult("No matching backups found, skipping restore.\n"), out, nil
			}
			return nil, restoreOutput{}, fmt.Errorf("no matching backup files available: %w", err)
		} else if err != nil {
			return nil, restoreOutput{}, err
		}

		out := restoreOutput{
			DBPath:         res.DBPath,
			Replica:        res.Replica,
			TXID:           res.TXID,
			DurationMS:     res.DurationMS,
			IntegrityCheck: res.IntegrityCheck,
		}
		msg := fmt.Sprintf("Restored %s from %s in %dms", res.DBPath, res.Replica, res.DurationMS)
		if res.TXID != "" {
			msg += fmt.Sprintf(" (txid %s)", res.TXID)
		}
		return textResult(msg + "\n"), out, nil
	}
}

func resolveRestoreReplica(ctx context.Context, opts MCPOptions, sourcePath string, configOverride *string, ifDBNotExists, checkDestination bool, opt *litestream.RestoreOptions) (*litestream.Replica, bool, error) {
	if litestream.IsURL(sourcePath) {
		if opt.OutputPath == "" {
			return nil, false, errors.New("output path is required when restoring from a replica URL")
		}
		if checkDestination {
			if err := validateRestoreDestination(opts, sourcePath, opt.OutputPath); err != nil {
				return nil, false, err
			}
		}
		if ifDBNotExists {
			if _, err := os.Stat(opt.OutputPath); err == nil {
				return nil, true, nil
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, false, fmt.Errorf("cannot access output path: %w", err)
			}
		}
		syncInterval := litestream.DefaultSyncInterval
		r, err := NewReplicaFromConfig(&ReplicaConfig{
			URL: sourcePath,
			ReplicaSettings: ReplicaSettings{
				SyncInterval: &syncInterval,
			},
		}, nil)
		if err != nil {
			return nil, false, err
		}
		return r, false, nil
	}

	configPath, err := resolveMCPConfig(opts, configOverride)
	if err != nil {
		return nil, false, err
	}
	cfg, err := ReadConfigNoLog(configPath, opts.expandEnv())
	if err != nil {
		return nil, false, err
	}
	dbPath, err := expand(sourcePath)
	if err != nil {
		return nil, false, err
	}
	dbConfig := cfg.DBConfig(dbPath)
	if dbConfig == nil {
		return nil, false, fmt.Errorf("database not found in config: %s", dbPath)
	}
	db, err := NewDBFromConfig(dbConfig)
	if err != nil {
		return nil, false, err
	}
	if db.Replica == nil {
		return nil, false, fmt.Errorf("database has no replica: %s", dbPath)
	}
	if opt.OutputPath == "" {
		opt.OutputPath = dbPath
	}
	if checkDestination {
		if err := validateRestoreDestination(opts, sourcePath, opt.OutputPath); err != nil {
			return nil, false, errors.Join(err, closeReplicaClient(db.Replica.Client))
		}
	}
	if ifDBNotExists {
		if _, err := os.Stat(opt.OutputPath); err == nil {
			return nil, true, closeReplicaClient(db.Replica.Client)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, false, errors.Join(fmt.Errorf("cannot access output path: %w", err), closeReplicaClient(db.Replica.Client))
		}
	}
	return db.Replica, false, nil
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

type restorePlanInput struct {
	Path      string  `json:"path" jsonschema:"Database path or replica URL."`
	Output    *string `json:"output,omitempty" jsonschema:"Target output path for the restore plan. Required for replica URLs; defaults to the database path for configured databases. Optional."`
	Config    *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
	TXID      *string `json:"txid,omitempty" jsonschema:"Preview restore up to a specific transaction ID. Optional."`
	Timestamp *string `json:"timestamp,omitempty" jsonschema:"Preview restore to a specific point-in-time (RFC3339). Optional."`
}

func RestorePlanTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[restorePlanInput, RestorePlan]) {
	return newRestorePlanTool(MCPOptions{ConfigPath: configPath})
}

func newRestorePlanTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[restorePlanInput, RestorePlan]) {
	inputSchema := nonNullableInputSchema[restorePlanInput]()
	requireNonEmptySchemaString(inputSchema, "path")
	tool := &mcp.Tool{
		Name:        "litestream_restore_plan",
		Description: "Preview the LTX files that a restore would fetch without writing or modifying any local files.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		InputSchema: inputSchema,
	}

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input restorePlanInput) (_ *mcp.CallToolResult, _ RestorePlan, retErr error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, RestorePlan{}, err
		}
		if err := validateSourcePath(opts, input.Path); err != nil {
			return nil, RestorePlan{}, err
		}

		opt := litestream.NewRestoreOptions()
		if input.Output != nil && *input.Output != "" {
			opt.OutputPath = *input.Output
		}
		if input.TXID != nil && *input.TXID != "" {
			txid, err := ltx.ParseTXID(*input.TXID)
			if err != nil {
				return nil, RestorePlan{}, fmt.Errorf("invalid txid: %w", err)
			}
			opt.TXID = txid
		}
		if input.Timestamp != nil && *input.Timestamp != "" {
			ts, err := time.Parse(time.RFC3339, *input.Timestamp)
			if err != nil {
				return nil, RestorePlan{}, errors.New("invalid timestamp, must specify in RFC3339 format (e.g. 2000-01-01T00:00:00Z)")
			}
			opt.Timestamp = ts
		}

		r, _, err := resolveRestoreReplica(ctx, opts, input.Path, input.Config, false, false, &opt)
		if err != nil {
			return nil, RestorePlan{}, err
		}
		defer func() {
			if closeErr := closeReplicaClient(r.Client); closeErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("close replica client: %w", closeErr))
			}
		}()

		plan, err := (&RestoreCommand{}).dryRunPlan(ctx, redactSourceURL(input.Path), r, opt)
		if errors.Is(err, litestream.ErrTxNotAvailable) {
			return nil, RestorePlan{}, fmt.Errorf("no matching backup files available: %w", err)
		} else if err != nil {
			return nil, RestorePlan{}, err
		}

		var buf strings.Builder
		fmt.Fprintf(&buf, "Restore plan for %s -> %s (%s): %d file(s), txid %s-%s\n",
			plan.Source, plan.TargetPath, plan.Replica, len(plan.Files), plan.MinTXID, plan.MaxTXID)
		return textResult(buf.String()), plan, nil
	}
}

func redactSourceURL(raw string) string {
	if !litestream.IsURL(raw) {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "<redacted-url>"
	}
	if u.User != nil {
		u.User = url.User("redacted")
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			lower := strings.ToLower(k)
			if strings.Contains(lower, "secret") ||
				strings.Contains(lower, "token") ||
				strings.Contains(lower, "pass") ||
				strings.Contains(lower, "key") ||
				strings.Contains(lower, "sig") ||
				strings.Contains(lower, "cred") {
				q.Set(k, "REDACTED")
			}
		}
		u.RawQuery = q.Encode()
	}
	return u.String()
}

type versionInput struct{}

type versionOutput struct {
	Version string `json:"version" jsonschema:"Running Litestream instance version."`
}

func VersionTool() (*mcp.Tool, mcp.ToolHandlerFor[versionInput, versionOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_version",
		Description: "Print the running Litestream instance's version.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)},
	}

	return tool, func(context.Context, *mcp.CallToolRequest, versionInput) (*mcp.CallToolResult, versionOutput, error) {
		return textResult(Version + "\n"), versionOutput{Version: Version}, nil
	}
}

type ltxInput struct {
	Path   string  `json:"path" jsonschema:"Database path or replica URL."`
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional, ignored for replica URLs."`
}

type ltxOutput struct {
	Files     []LTXFileInfo `json:"files" jsonschema:"LTX files for the database or replica URL (bounded)."`
	Truncated bool          `json:"truncated,omitempty" jsonschema:"Whether results were truncated at the server limit."`
}

func LTXTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[ltxInput, ltxOutput]) {
	return newLTXTool(MCPOptions{ConfigPath: configPath})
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

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input ltxInput) (_ *mcp.CallToolResult, _ ltxOutput, retErr error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, ltxOutput{}, err
		}
		if err := validateSourcePath(opts, input.Path); err != nil {
			return nil, ltxOutput{}, err
		}

		var r *litestream.Replica
		if litestream.IsURL(input.Path) {
			var err error
			r, err = NewReplicaFromConfig(&ReplicaConfig{URL: input.Path}, nil)
			if err != nil {
				return nil, ltxOutput{}, err
			}
		} else {
			configPath, err := resolveMCPConfig(opts, input.Config)
			if err != nil {
				return nil, ltxOutput{}, err
			}
			cfg, err := ReadConfigNoLog(configPath, opts.expandEnv())
			if err != nil {
				return nil, ltxOutput{}, err
			}
			dbPath, err := expand(input.Path)
			if err != nil {
				return nil, ltxOutput{}, err
			}
			dbConfig := cfg.DBConfig(dbPath)
			if dbConfig == nil {
				return nil, ltxOutput{}, fmt.Errorf("database not found in config: %s", dbPath)
			}
			db, err := NewDBFromConfig(dbConfig)
			if err != nil {
				return nil, ltxOutput{}, err
			}
			if db.Replica == nil {
				return nil, ltxOutput{}, fmt.Errorf("database has no replica: %s", dbPath)
			}
			r = db.Replica
		}
		defer func() {
			retErr = errors.Join(retErr, closeReplicaClient(r.Client))
		}()

		files, truncated, err := listReplicaLTXFiles(ctx, r.Client, 0, maxMCPLTXFiles)
		if err != nil {
			return nil, ltxOutput{}, err
		}

		var buf strings.Builder
		w := tabwriter.NewWriter(&buf, 0, 8, 2, ' ', 0)
		fmt.Fprintln(w, "min_txid\tmax_txid\tsize\tcreated")
		for _, f := range files {
			fmt.Fprintf(w, "%s\t%s\t%d\t%s\n", f.MinTXID, f.MaxTXID, f.Size, f.Timestamp)
		}
		_ = w.Flush()
		if truncated {
			fmt.Fprintf(&buf, "(truncated at %d files)\n", maxMCPLTXFiles)
		}

		return textResult(buf.String()), ltxOutput{Files: files, Truncated: truncated}, nil
	}
}

type statusInput struct {
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
	Path   *string `json:"path,omitempty" jsonschema:"Filter to a specific database path. Optional."`
}

type statusOutput struct {
	Statuses []DBStatus `json:"statuses" jsonschema:"On-disk replication status for each matching database."`
}

func StatusTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[statusInput, statusOutput]) {
	return newStatusTool(MCPOptions{ConfigPath: configPath})
}

func newStatusTool(opts MCPOptions) (*mcp.Tool, mcp.ToolHandlerFor[statusInput, statusOutput]) {
	tool := &mcp.Tool{
		Name:        "litestream_status",
		Description: "Display replication status including database path, status, local transaction ID, and WAL size.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: nonNullableInputSchema[statusInput](),
	}

	return tool, func(_ context.Context, _ *mcp.CallToolRequest, input statusInput) (_ *mcp.CallToolResult, _ statusOutput, retErr error) {
		configPath, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, statusOutput{}, err
		}
		_, dbs, err := loadConfiguredDBs(configPath, opts.expandEnv())
		if err != nil {
			return nil, statusOutput{}, err
		}
		defer func() {
			retErr = errors.Join(retErr, closeDBReplicaClients(dbs))
		}()

		filterPath := ""
		if input.Path != nil && *input.Path != "" {
			filterPath = *input.Path
		}

		statusCmd := &StatusCommand{}
		statuses := make([]DBStatus, 0, len(dbs))
		for _, db := range dbs {
			if filterPath != "" && db.Path() != filterPath {
				continue
			}
			statuses = append(statuses, statusCmd.getDBStatus(db))
		}

		var buf strings.Builder
		w := tabwriter.NewWriter(&buf, 0, 8, 2, ' ', 0)
		fmt.Fprintln(w, "database\tstatus\tlocal txid\twal size")
		for _, st := range statuses {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", st.Database, st.Status, st.LocalTXID, st.WALSize)
		}
		_ = w.Flush()

		return textResult(buf.String()), statusOutput{Statuses: statuses}, nil
	}
}

type resetInput struct {
	Path   string  `json:"path" jsonschema:"Database path to reset."`
	Config *string `json:"config,omitempty" jsonschema:"Path to the Litestream config file. Optional."`
}

type resetOutput struct {
	Path     string `json:"path" jsonschema:"Database path."`
	MetaPath string `json:"meta_path" jsonschema:"Local Litestream metadata directory path."`
	Reset    bool   `json:"reset" jsonschema:"Whether local LTX state was removed."`
	Message  string `json:"message" jsonschema:"Human-readable result summary."`
}

func ResetTool(configPath string) (*mcp.Tool, mcp.ToolHandlerFor[resetInput, resetOutput]) {
	return newResetTool(MCPOptions{ConfigPath: configPath})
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

	return tool, func(ctx context.Context, _ *mcp.CallToolRequest, input resetInput) (_ *mcp.CallToolResult, _ resetOutput, retErr error) {
		if err := validateRequiredPath(input.Path); err != nil {
			return nil, resetOutput{}, err
		}

		dbPath := input.Path
		if !filepath.IsAbs(dbPath) {
			var err error
			if dbPath, err = filepath.Abs(dbPath); err != nil {
				return nil, resetOutput{}, err
			}
		}

		if opts.DisableOfflineReset {
			return nil, resetOutput{}, errors.New("litestream_reset is disabled in standalone mode unless -allow-offline-reset is enabled")
		}

		if isManagedDBPath(opts, dbPath) {
			return nil, resetOutput{}, fmt.Errorf("refusing to reset local state for actively managed database %q while replication is running", dbPath)
		}

		configPath, err := resolveMCPConfig(opts, input.Config)
		if err != nil {
			return nil, resetOutput{}, err
		}
		resolvedConfigPath, explicitConfig := resolveConfigPath(configPath)

		var dbConfig *DBConfig
		cfg, configErr := ReadConfigNoLog(resolvedConfigPath, opts.expandEnv())
		if configErr != nil && (explicitConfig || !errors.Is(configErr, ErrConfigFileNotFound)) {
			return nil, resetOutput{}, fmt.Errorf("cannot read config: %w", configErr)
		}
		if configErr == nil {
			for _, dbc := range cfg.DBs {
				expandedPath := dbc.Path
				if expandedPath == "" {
					continue
				}
				if !filepath.IsAbs(expandedPath) {
					expandedPath, _ = filepath.Abs(expandedPath)
				}
				if expandedPath == dbPath {
					dbConfig = dbc
					break
				}
			}
		}

		if opts.PinConfig && dbConfig == nil {
			return nil, resetOutput{}, fmt.Errorf("database %q is not configured in pinned config", dbPath)
		}

		if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
			return nil, resetOutput{}, fmt.Errorf("database does not exist: %s", dbPath)
		} else if err != nil {
			return nil, resetOutput{}, fmt.Errorf("cannot access database: %w", err)
		}

		var db *litestream.DB
		if dbConfig != nil {
			var err error
			db, err = NewDBFromConfig(dbConfig)
			if err != nil {
				return nil, resetOutput{}, fmt.Errorf("cannot create database from config: %w", err)
			}
			if db.Replica != nil {
				defer func() {
					retErr = errors.Join(retErr, closeReplicaClient(db.Replica.Client))
				}()
			}
		} else {
			db = litestream.NewDB(dbPath)
		}

		metaPath := db.MetaPath()
		if _, err := os.Stat(metaPath); errors.Is(err, os.ErrNotExist) {
			msg := fmt.Sprintf("No local state to reset for %s (meta directory does not exist: %s)", dbPath, metaPath)
			out := resetOutput{Path: dbPath, MetaPath: metaPath, Reset: false, Message: msg}
			return textResult(msg + "\n"), out, nil
		} else if err != nil {
			return nil, resetOutput{}, fmt.Errorf("cannot access meta directory: %w", err)
		}

		canonicalDB := canonicalPathOrClean(dbPath)
		runReset := func() error {
			if isManagedDBPath(opts, dbPath) {
				return fmt.Errorf("refusing to reset local state for actively managed database %q while replication is running", dbPath)
			}
			if err := db.ResetLocalState(ctx); err != nil {
				return fmt.Errorf("reset failed: %w", err)
			}
			return nil
		}
		if opts.WithUnmanagedDB != nil {
			if err := opts.WithUnmanagedDB(canonicalDB, runReset); err != nil {
				return nil, resetOutput{}, err
			}
		} else if err := runReset(); err != nil {
			return nil, resetOutput{}, err
		}

		msg := fmt.Sprintf("Reset complete for %s. Next replication sync will create a fresh snapshot.", dbPath)
		out := resetOutput{Path: dbPath, MetaPath: metaPath, Reset: true, Message: msg}
		return textResult(msg + "\n"), out, nil
	}
}

func textResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}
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
