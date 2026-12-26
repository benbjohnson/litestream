package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/benbjohnson/litestream/internal/testingutil"
)

func TestMCPStdioSubprocessHelper(t *testing.T) {
	if os.Getenv("LITESTREAM_TEST_MCP_STDIO") != "1" {
		return
	}
	Version = "v1.2.3-stdio"
	if err := NewMain().Run(context.Background(), []string{"mcp"}); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func TestMCPCommandStdioSubprocess(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMCPStdioSubprocessHelper$")
	cmd.Env = append(os.Environ(), "LITESTREAM_TEST_MCP_STDIO=1")

	client := mcp.NewClient(&mcp.Implementation{Name: "stdio-test-client", Version: "v1.0.0"}, nil)
	session, err := client.Connect(t.Context(), &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatalf("connect stdio transport: %v", err)
	}

	res := callMCPTool(t, session, "litestream_version", map[string]any{})
	if got := textContent(t, res); got != "v1.2.3-stdio\n" {
		t.Fatalf("stdio version=%q, want %q", got, "v1.2.3-stdio\n")
	}

	// Closing session closes stdin (EOF), which should shut down the subprocess cleanly.
	if err := session.Close(); err != nil {
		t.Fatalf("close stdio session: %v", err)
	}
}

func TestMCPCommandValidation(t *testing.T) {
	t.Run("rejects stdin config", func(t *testing.T) {
		err := (&MCPCommand{}).Run(t.Context(), []string{"-config", "-"})
		if err == nil || !strings.Contains(err.Error(), "stdin") {
			t.Fatalf("expected stdin rejection, got %v", err)
		}
	})

	t.Run("rejects auth-token in stdio mode", func(t *testing.T) {
		err := (&MCPCommand{}).Run(t.Context(), []string{"-auth-token", "secret"})
		if err == nil || !strings.Contains(err.Error(), "-addr") {
			t.Fatalf("expected HTTP-only error, got %v", err)
		}
	})

	t.Run("rejects non-loopback HTTP without auth", func(t *testing.T) {
		err := (&MCPCommand{}).Run(t.Context(), []string{"-addr", "0.0.0.0:0"})
		if err == nil || !strings.Contains(err.Error(), "non-loopback") {
			t.Fatalf("expected non-loopback policy error, got %v", err)
		}
	})

	t.Run("rejects empty auth-token flag", func(t *testing.T) {
		err := (&MCPCommand{}).Run(t.Context(), []string{"-addr", "127.0.0.1:0", "-auth-token", ""})
		if err == nil || !strings.Contains(err.Error(), "invalid -auth-token") {
			t.Fatalf("expected invalid -auth-token error, got %v", err)
		}
	})

	t.Run("HTTP bind error propagates", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		err = (&MCPCommand{}).Run(t.Context(), []string{"-addr", ln.Addr().String()})
		if err == nil {
			t.Fatal("expected bind error")
		}
	})

	t.Run("HTTP cancels cleanly on context done", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		if err := (&MCPCommand{}).Run(ctx, []string{"-addr", "127.0.0.1:0"}); err != nil {
			t.Fatalf("expected clean shutdown, got %v", err)
		}
	})

	t.Run("explicit false flag overrides config allow-unauthenticated-remote", func(t *testing.T) {
		cfgFile := t.TempDir() + "/litestream.yml"
		if err := os.WriteFile(cfgFile, []byte("mcp-allow-unauthenticated-remote: true\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		err := (&MCPCommand{}).Run(t.Context(), []string{"-config", cfgFile, "-addr", "0.0.0.0:0", "-allow-unauthenticated-remote=false"})
		if err == nil || !strings.Contains(err.Error(), "non-loopback") {
			t.Fatalf("expected non-loopback rejection when flag=false overrides config=true, got %v", err)
		}
	})

	t.Run("standalone disables offline reset by default and honors no-expand-env", func(t *testing.T) {
		t.Setenv("LITESTREAM_TEST_LITERAL", "expanded-value")
		cfgFile := t.TempDir() + "/litestream.yml"
		cfg := "dbs:\n  - path: /tmp/$LITESTREAM_TEST_LITERAL.db\n    replica:\n      type: file\n      path: /tmp/rep\n"
		if err := os.WriteFile(cfgFile, []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}

		var gotServer *MCPServer
		cmd := &MCPCommand{
			runStdio: func(_ context.Context, s *MCPServer) error {
				gotServer = s
				return nil
			},
		}
		if err := cmd.Run(t.Context(), []string{"-config", cfgFile, "-no-expand-env"}); err != nil {
			t.Fatal(err)
		}
		if gotServer == nil {
			t.Fatal("expected server to be constructed")
		}

		clientTransport, serverTransport := mcp.NewInMemoryTransports()
		serverSession, err := gotServer.mcpServer.Connect(t.Context(), serverTransport, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer serverSession.Close()
		client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "v1"}, nil)
		session, err := client.Connect(t.Context(), clientTransport, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()

		// Verify -no-expand-env preserved the literal $LITESTREAM_TEST_LITERAL path.
		res := callMCPTool(t, session, "litestream_databases", nil)
		dbs := res.StructuredContent.(map[string]any)["databases"].([]any)
		if len(dbs) != 1 || dbs[0].(map[string]any)["path"] != testingutil.AbsPath(t, "/tmp/$LITESTREAM_TEST_LITERAL.db") {
			t.Fatalf("expected literal unexpanded path, got %v", dbs)
		}

		// Verify standalone reset is refused by default.
		callMCPToolError(t, session, "litestream_reset", map[string]any{"path": "/tmp/$LITESTREAM_TEST_LITERAL.db"}, "standalone mode")
	})
}
