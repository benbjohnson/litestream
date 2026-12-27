package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/benbjohnson/litestream"
)

// MonitorCommand represents the command to monitor replication status.
type MonitorCommand struct {
	out io.Writer // defaults to os.Stdout
}

// Run executes the monitor command.
func (c *MonitorCommand) Run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("litestream-monitor", flag.ContinueOnError)
	socketPath := fs.String("socket", "/var/run/litestream.sock", "control socket path")
	dbFilter := fs.String("db", "", "filter to specific database path")
	jsonOutput := fs.Bool("json", false, "output raw NDJSON without formatting")
	fs.Usage = c.Usage
	if err := fs.Parse(args); err != nil {
		return err
	}

	if fs.NArg() > 0 {
		return fmt.Errorf("too many arguments")
	}

	// Create HTTP client that connects via Unix socket.
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(dialCtx, "unix", *socketPath)
			},
		},
	}

	req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to connect to control socket: %w\nTry: ensure litestream replicate is running with a configured socket: block (see https://litestream.io/reference/config/#socket)", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var errResp litestream.ErrorResponse
		if err := json.Unmarshal(body, &errResp); err == nil && errResp.Error != "" {
			return fmt.Errorf("monitor failed: %s", errResp.Error)
		}
		if msg := strings.TrimSpace(string(body)); msg != "" {
			return fmt.Errorf("monitor failed: %s", msg)
		}
		return fmt.Errorf("monitor failed: %s", resp.Status)
	}

	out := c.out
	if out == nil {
		out = os.Stdout
	}
	if !*jsonOutput {
		fmt.Fprintf(out, "[%s] Connected\n", time.Now().Format(time.RFC3339))
	}

	// Stream NDJSON events.
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}

		var event litestream.StatusEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			return fmt.Errorf("failed to parse event: %w", err)
		}

		if event.Type == "overflow" {
			if *jsonOutput {
				fmt.Fprintln(out, line)
			}
			msg := event.Error
			if msg == "" {
				msg = "monitor event queue overflowed; resubscribe required"
			}
			return fmt.Errorf("monitor stream overflowed: %s", msg)
		}

		if *dbFilter != "" && (event.Database == nil || event.Database.Path != *dbFilter) {
			continue
		}

		if *jsonOutput {
			fmt.Fprintln(out, line)
			continue
		}

		c.printEvent(out, &event)
	}

	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("error reading stream: %w", err)
	}

	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("monitor stream closed unexpectedly")
}

// printEvent formats and prints a status event.
func (c *MonitorCommand) printEvent(out io.Writer, event *litestream.StatusEvent) {
	switch event.Type {
	case "full":
		if event.Database == nil {
			return
		}
		c.printDatabaseStatus(out, event.Database)

	case "sync":
		if event.Database == nil {
			return
		}
		fmt.Fprintf(out, "[%s] SYNC %s -> txid:%s\n",
			event.Timestamp.Format(time.RFC3339),
			event.Database.Path,
			event.Database.ReplicaTXID)
	}
}

// printDatabaseStatus prints the status of a single database.
func (c *MonitorCommand) printDatabaseStatus(out io.Writer, db *litestream.DatabaseStatus) {
	status := db.Status
	if !db.Enabled {
		status = "disabled"
	}

	txidInfo := ""
	if db.LocalTXID != "" {
		txidInfo = fmt.Sprintf(" local:%s", db.LocalTXID)
	}
	if db.ReplicaTXID != "" {
		txidInfo += fmt.Sprintf(" replica:%s", db.ReplicaTXID)
	}
	if db.SyncLag > 0 {
		txidInfo += fmt.Sprintf(" lag:%d", db.SyncLag)
	}

	fmt.Fprintf(out, "  %s [%s]%s\n", db.Path, status, txidInfo)
}

// Usage prints the help text for the monitor command.
func (c *MonitorCommand) Usage() {
	fmt.Println(`
usage: litestream monitor [OPTIONS]

Monitor replication status in real-time.

Connects to the litestream control socket and streams replication events
as they occur. Events are emitted when LTX files are uploaded to replicas.

The control socket is disabled by default. Enable it in the config used by
litestream replicate:

  socket:
    enabled: true
    path: /var/run/litestream.sock

Options:
  -socket PATH
      Path to control socket (default: /var/run/litestream.sock).

  -db PATH
      Filter events to a specific database path.

  -json
      Output raw NDJSON without formatting.

Examples:
  # Monitor all databases.
  $ litestream monitor

  # Monitor a specific database.
  $ litestream monitor -db /data/app.db

  # Stream NDJSON for piping to other tools.
  $ litestream monitor -json | jq .
`[1:])
}
