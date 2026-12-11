package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/benbjohnson/litestream/internal"
)

// MCPCommand runs a standalone Litestream MCP server over stdio (default) or HTTP.
type MCPCommand struct {
	// runStdio overrides stdio execution in unit tests when non-nil.
	runStdio func(ctx context.Context, s *MCPServer) error
}

// Run executes the standalone MCP command.
func (c *MCPCommand) Run(ctx context.Context, args []string) error {
	// Keep stdout clean for stdio JSON-RPC framing from the very start.
	internal.InitLog(os.Stderr, "INFO", "text", false)

	fs := flag.NewFlagSet("litestream-mcp", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	configPath, noExpandEnv := registerConfigFlag(fs)
	addr := fs.String("addr", "", "HTTP listen address (defaults to stdio transport when empty)")
	authToken := fs.String("auth-token", "", "Bearer token required for HTTP requests (HTTP mode only)")
	allowUnauthRemote := fs.Bool("allow-unauthenticated-remote", false, "Allow non-loopback HTTP bind without -auth-token (trusted proxy only)")
	allowOfflineReset := fs.Bool("allow-offline-reset", false, "Allow litestream_reset in standalone mode when no daemon owns the database")
	socketPath := fs.String("socket", "", "Pinned Unix control socket path for daemon control tools")
	allowDaemonMutations := fs.Bool("allow-daemon-mutations", false, "Allow mutating daemon control tools (sync, start, stop, register, unregister)")
	fs.Usage = c.Usage
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("too many arguments")
	}

	resolvedConfigPath, explicitConfig := resolveConfigPath(*configPath)
	if resolvedConfigPath == stdinConfigPath {
		return errors.New("stdin config (\"-\") is not supported for litestream mcp")
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})

	expandEnv := !*noExpandEnv
	opts := MCPOptions{
		ConfigPath:          *configPath,
		ExpandEnv:           &expandEnv,
		DisableOfflineReset: !*allowOfflineReset,
	}

	cfg, cfgErr := ReadConfigNoLog(resolvedConfigPath, expandEnv)
	if cfgErr != nil && (explicitConfig || !errors.Is(cfgErr, ErrConfigFileNotFound)) {
		return cfgErr
	}
	if cfgErr == nil {
		opts.AllowedRestoreDir = cfg.MCPAllowedRestoreDir
	}

	// Unified daemon control option resolution across both stdio and HTTP:
	// explicit CLI flags take precedence over YAML config.
	if setFlags["socket"] {
		opts.SocketPath = *socketPath
	} else if cfgErr == nil && cfg.Socket.Enabled {
		opts.SocketPath = cfg.Socket.Path
	}
	if setFlags["allow-daemon-mutations"] {
		opts.AllowDaemonMutations = *allowDaemonMutations
	} else if cfgErr == nil {
		opts.AllowDaemonMutations = cfg.MCPAllowDaemonMutations
	}

	if *addr == "" {
		if setFlags["auth-token"] || setFlags["allow-unauthenticated-remote"] {
			return errors.New("-auth-token and -allow-unauthenticated-remote are only valid with -addr (HTTP mode)")
		}
		server, err := NewMCPWithOptions(ctx, opts)
		if err != nil {
			return err
		}
		return c.runStdioMode(ctx, server)
	}

	if setFlags["auth-token"] {
		if err := validateMCPAuthToken(*authToken); err != nil {
			return fmt.Errorf("invalid -auth-token: %w", err)
		}
		opts.AuthToken = *authToken
	} else if cfgErr == nil {
		opts.AuthToken = cfg.MCPAuthToken
	}

	if setFlags["allow-unauthenticated-remote"] {
		opts.AllowUnauthenticatedRemote = *allowUnauthRemote
	} else if cfgErr == nil {
		opts.AllowUnauthenticatedRemote = cfg.MCPAllowUnauthenticatedRemote
	}

	if !isLoopbackAddr(*addr) {
		opts.PinConfig = true
	}

	server, err := NewMCPWithOptions(ctx, opts)
	if err != nil {
		return err
	}
	if err := server.Start(*addr); err != nil {
		return err
	}

	signals := signalChan()
	defer signal.Stop(signals)

	var serveErr error
	select {
	case serveErr = <-server.errCh:
	case <-signals:
	case <-ctx.Done():
	}

	closeErr := server.Close()
	return errors.Join(serveErr, closeErr)
}

func (c *MCPCommand) runStdioMode(ctx context.Context, server *MCPServer) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	signals := signalChan()
	defer signal.Stop(signals)

	go func() {
		select {
		case <-signals:
			cancel()
		case <-runCtx.Done():
		}
	}()

	var err error
	if c.runStdio != nil {
		err = c.runStdio(runCtx, server)
	} else {
		err = server.RunStdio(runCtx)
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// RunStdio serves the MCP protocol over standard input and output.
func (s *MCPServer) RunStdio(ctx context.Context) error {
	return s.mcpServer.Run(ctx, &mcp.StdioTransport{})
}

// Usage prints the help screen to STDERR so stdio JSON-RPC is never polluted.
func (c *MCPCommand) Usage() {
	fmt.Fprintf(os.Stderr, `
The mcp command runs a standalone Litestream MCP server over stdio (default)
or Streamable HTTP (-addr).

Usage:

	litestream mcp [arguments]

Arguments:

	-config PATH
	    Specifies the configuration file.
	    Defaults to %s

	-no-expand-env
	    Disables environment variable expansion in configuration file.

	-addr ADDR
	    Serve MCP over Streamable HTTP at ADDR instead of stdio.

	-auth-token TOKEN
	    Require Bearer token authentication on HTTP requests (HTTP mode only).

	-allow-unauthenticated-remote
	    Allow binding -addr to a non-loopback address without -auth-token
	    (for trusted reverse-proxy deployments only).

	-allow-offline-reset
	    Allow litestream_reset in standalone mode (disabled by default to avoid
	    mutating local state owned by a separate running daemon).

	-socket PATH
	    Pin a Unix control socket path to enable daemon control MCP tools.

	-allow-daemon-mutations
	    Enable mutating daemon control tools (sync, start, stop, register,
	    unregister). Defaults to read-only list and daemon_info only.

`[1:], DefaultConfigPath())
}
