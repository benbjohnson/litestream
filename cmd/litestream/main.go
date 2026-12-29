package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/url"
	"os"
	"os/user"
	"path"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/superfly/ltx"
	_ "golang.org/x/crypto/x509roots/fallback"
	"gopkg.in/yaml.v2"
	_ "modernc.org/sqlite"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/abs"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/gs"
	"github.com/benbjohnson/litestream/internal"
	"github.com/benbjohnson/litestream/nats"
	"github.com/benbjohnson/litestream/oss"
	"github.com/benbjohnson/litestream/s3"
	"github.com/benbjohnson/litestream/sftp"
	"github.com/benbjohnson/litestream/webdav"
)

// Version is set via -ldflags "-X main.Version=..." on release and Makefile
// builds; otherwise it is resolved from embedded VCS build info at startup.
var Version = defaultVersion

func init() {
	bi, _ := debug.ReadBuildInfo()
	Version = resolveVersion(Version, bi)
}

// errStop is a terminal error for indicating program should quit.
var errStop = errors.New("stop")

// Sentinel errors for configuration validation
var (
	ErrInvalidSnapshotInterval         = errors.New("snapshot interval must be greater than 0")
	ErrInvalidSnapshotRetention        = errors.New("snapshot retention must be greater than 0")
	ErrInvalidCompactionInterval       = errors.New("compaction interval must be greater than 0")
	ErrInvalidSyncInterval             = errors.New("sync interval must be greater than 0")
	ErrInvalidL0Retention              = errors.New("l0 retention must not be negative")
	ErrInvalidL0RetentionCheckInterval = errors.New("l0 retention check interval must be greater than 0")
	ErrInvalidShutdownSyncTimeout      = errors.New("shutdown-sync-timeout must be >= 0")
	ErrInvalidShutdownSyncInterval     = errors.New("shutdown sync interval must be greater than 0")
	ErrInvalidHeartbeatURL             = errors.New("heartbeat URL must be a valid HTTP or HTTPS URL")
	ErrInvalidHeartbeatInterval        = errors.New("heartbeat interval must be at least 1 minute")
	ErrInvalidHeartbeatProbeInterval   = errors.New("heartbeat probe interval must be 0 (disabled) or at least 1 minute")
	ErrConfigFileNotFound              = errors.New("config file not found")
)

// ConfigValidationError wraps a validation error with additional context
type ConfigValidationError struct {
	Err   error
	Field string
	Value any
}

func (e *ConfigValidationError) Error() string {
	if e.Value != nil {
		return fmt.Sprintf("%s: %v (got %v)", e.Field, e.Err, e.Value)
	}
	return fmt.Sprintf("%s: %v", e.Field, e.Err)
}

func (e *ConfigValidationError) Unwrap() error {
	return e.Err
}

func main() {
	internal.InitLog(os.Stdout, "INFO", "text", false)

	m := NewMain()
	if err := m.Run(context.Background(), os.Args[1:]); errors.Is(err, errStop) {
		os.Exit(1)
	} else if errors.Is(err, flag.ErrHelp) {
		for _, arg := range os.Args[1:] {
			if arg == "-h" || arg == "-help" || arg == "--help" {
				os.Exit(0)
			}
		}
		os.Exit(1)
	} else if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Error: %s\n", err)
		var usageErr *usageError
		if errors.As(err, &usageErr) && usageErr.hint != "" {
			_, _ = fmt.Fprintf(os.Stderr, "Try: %s\n", usageErr.hint)
		}
		os.Exit(1)
	}
}

type usageError struct {
	message string
	hint    string
}

func (e *usageError) Error() string {
	return e.message
}

// Main represents the main program execution.
type Main struct{}

// NewMain returns a new instance of Main.
func NewMain() *Main {
	return &Main{}
}

// Run executes the program.
func (m *Main) Run(ctx context.Context, args []string) (err error) {
	// Copy "LITESTREAM" environment credentials. This comes before the Windows
	// service check: the service replicates too, and without the copy its S3
	// client found no credentials.
	copiedLegacyEnv := applyLitestreamEnv()

	// Execute replication command if running as a Windows service.
	if isService, err := isWindowsService(); err != nil {
		return err
	} else if isService {
		return runWindowsService(ctx)
	}

	// Extract command name.
	var cmd string
	if len(args) > 0 {
		cmd, args = args[0], args[1:]
	}

	switch {
	case cmd == "":
		m.Usage()
		return flag.ErrHelp
	case cmd == "databases":
		return (&DatabasesCommand{}).Run(ctx, args)
	case cmd == "doctor":
		return (&DoctorCommand{copiedLegacyEnv: copiedLegacyEnv}).Run(ctx, args)
	case cmd == "replicate":
		return m.runReplicate(ctx, args)

	case cmd == "monitor":
		return (&MonitorCommand{}).Run(ctx, args)
	case cmd == "start":
		return (&StartCommand{}).Run(ctx, args)
	case cmd == "stop":
		return (&StopCommand{}).Run(ctx, args)
	case cmd == "register":
		return (&RegisterCommand{}).Run(ctx, args)
	case cmd == "unregister":
		return (&UnregisterCommand{}).Run(ctx, args)
	case cmd == "reset":
		return (&ResetCommand{}).Run(ctx, args)
	case cmd == "restore":
		return (&RestoreCommand{}).Run(ctx, args)
	case cmd == "status":
		return (&StatusCommand{}).Run(ctx, args)
	case cmd == "sync":
		return (&SyncCommand{}).Run(ctx, args)
	case cmd == "list":
		return (&ListCommand{}).Run(ctx, args)
	case cmd == "info":
		return (&InfoCommand{}).Run(ctx, args)
	case cmd == "version":
		return (&VersionCommand{}).Run(ctx, args)
	case cmd == "ltx":
		return (&LTXCommand{}).Run(ctx, args)
	case cmd == "mcp":
		return (&MCPCommand{}).Run(ctx, args)
	case cmd == "wal":
		// Deprecated: Keep for backward compatibility
		fmt.Fprintln(os.Stderr, "Warning: 'wal' command is deprecated, please use 'ltx' instead")
		return (&LTXCommand{}).Run(ctx, args)

	// Handle help and invalid input after dispatching commands.
	case cmd == "help", cmd == "-h", cmd == "-help", cmd == "--help":
		m.Usage()
		return nil
	case strings.HasPrefix(cmd, "-"):
		return misplacedFlagError(cmd)
	default:
		return fmt.Errorf("litestream %s: unknown command", cmd)
	}
}

// misplacedFlagError returns a usage error for a flag that appears before the
// subcommand, e.g. "litestream -config c.yml databases". Only the subcommands
// parse flags, so the hint shows where the flag belongs rather than guessing
// the intended command. Shell aliases that lead with -config are pointed at
// LITESTREAM_CONFIG, which works in any position.
func misplacedFlagError(arg string) error {
	name := strings.TrimLeft(strings.SplitN(arg, "=", 2)[0], "-")
	if name == "config" {
		return &usageError{
			message: "flags must come after the subcommand",
			hint: "litestream <command> -config PATH\n" +
				" or: LITESTREAM_CONFIG=PATH litestream <command>",
		}
	}
	return &usageError{
		message: "flags must come after the subcommand",
		hint:    "litestream <command> [flags]",
	}
}

// Usage prints the help screen to STDOUT.
func (m *Main) Usage() {
	fmt.Println(`
litestream is a tool for replicating SQLite databases.

Usage:

	litestream <command> [arguments]

The commands are:

	databases    list databases specified in config file
	doctor       diagnose and optionally fix S3 region configuration
	info         show daemon information
	list         list all managed databases
	ltx          list available LTX files for a database
	mcp          runs a standalone MCP server (stdio or HTTP)
	monitor      stream replication status in real-time
	register     register a database for replication
	replicate    runs a server to replicate databases
	reset        reset local state for a database
	restore      recovers database backup from a replica
	start        start replication for a database
	status       display replication status for databases
	stop         stop replication for a database
	sync         force an immediate sync for a database
	unregister   unregister a database from replication
	version      prints the binary version
`[1:])
}

// Config represents a configuration file for the litestream daemon.
type Config struct {
	// Global replica settings that serve as defaults for all replicas
	ReplicaSettings `yaml:",inline"`

	// Bind address for serving metrics.
	Addr string `yaml:"addr"`

	// Socket configuration for control commands.
	Socket litestream.SocketConfig `yaml:"socket"`

	// List of stages in a multi-level compaction.
	// Only includes L1 through the last non-snapshot level.
	Levels []*CompactionLevelConfig `yaml:"levels"`

	// Snapshot configuration
	Snapshot SnapshotConfig `yaml:"snapshot"`

	// Validation configuration
	Validation ValidationConfig `yaml:"validation"`

	// L0 retention settings
	L0Retention              *time.Duration `yaml:"l0-retention"`
	L0RetentionCheckInterval *time.Duration `yaml:"l0-retention-check-interval"`

	// Verify TXID consistency at destination level after each compaction.
	// When enabled, logs warnings if gaps or overlaps are detected.
	VerifyCompaction bool `yaml:"verify-compaction"`

	// Retention configuration
	Retention RetentionConfig `yaml:"retention"`

	// Heartbeat settings (global defaults)
	HeartbeatURL           string         `yaml:"heartbeat-url"`
	HeartbeatInterval      *time.Duration `yaml:"heartbeat-interval"`
	HeartbeatProbeInterval time.Duration  `yaml:"heartbeat-probe-interval"`

	// List of databases to manage.
	DBs []*DBConfig `yaml:"dbs"`

	// Subcommand to execute during replication.
	// Litestream will shutdown when subcommand exits.
	Exec string `yaml:"exec"`

	// Logging
	Logging internal.LoggingConfig `yaml:"logging"`

	// MCP server options
	MCPAddr                       string `yaml:"mcp-addr"`
	MCPAuthToken                  string `yaml:"mcp-auth-token"`
	MCPAllowUnauthenticatedRemote bool   `yaml:"mcp-allow-unauthenticated-remote"`
	MCPAllowedRestoreDir          string `yaml:"mcp-allowed-restore-dir"`
	MCPAllowDaemonMutations       bool   `yaml:"mcp-allow-daemon-mutations"`

	// Shutdown sync retry settings
	ShutdownTimeout      time.Duration  `yaml:"-"`
	ShutdownSyncTimeout  *time.Duration `yaml:"shutdown-sync-timeout"`
	ShutdownSyncInterval *time.Duration `yaml:"shutdown-sync-interval"`

	// Path to the config file
	// This is only used internally to pass the config path to the MCP tool
	ConfigPath string `yaml:"-"`
}

// SnapshotConfig configures snapshots.
type SnapshotConfig struct {
	Interval  *time.Duration `yaml:"interval"`
	Retention *time.Duration `yaml:"retention"`
}

// RetentionConfig configures retention enforcement behavior.
type RetentionConfig struct {
	Enabled *bool `yaml:"enabled"`
}

// ValidationConfig configures periodic validation checks.
type ValidationConfig struct {
	Interval *time.Duration `yaml:"interval"`
}

// propagateGlobalSettings copies global replica settings to individual replica configs.
func (c *Config) propagateGlobalSettings() {
	for _, dbc := range c.DBs {
		// Handle both old-style 'replicas' and new-style 'replica'
		if dbc.Replica != nil {
			dbc.Replica.SetDefaults(&c.ReplicaSettings)
		}
		for _, rc := range dbc.Replicas {
			rc.SetDefaults(&c.ReplicaSettings)
		}
	}
}

func (c *Config) applyDBSnapshotConfig(globalIntervalSet, globalRetentionSet bool) error {
	var interval *time.Duration
	var intervalDB string
	var retention *time.Duration
	var retentionDB string

	for _, db := range c.DBs {
		dbID := db.Path
		if dbID == "" {
			dbID = db.Dir
		}
		if db.Snapshot.Interval != nil {
			if interval != nil && *interval != *db.Snapshot.Interval {
				return fmt.Errorf("conflicting database snapshot intervals: %s has %v, %s has %v", intervalDB, *interval, dbID, *db.Snapshot.Interval)
			}
			interval = db.Snapshot.Interval
			intervalDB = dbID
		}
		if db.Snapshot.Retention != nil {
			if retention != nil && *retention != *db.Snapshot.Retention {
				return fmt.Errorf("conflicting database snapshot retentions: %s has %v, %s has %v", retentionDB, *retention, dbID, *db.Snapshot.Retention)
			}
			retention = db.Snapshot.Retention
			retentionDB = dbID
		}
	}

	if !globalIntervalSet && interval != nil {
		c.Snapshot.Interval = interval
	}
	if !globalRetentionSet && retention != nil {
		c.Snapshot.Retention = retention
	}
	return nil
}

// DefaultConfig returns a new instance of Config with defaults set.
func DefaultConfig() Config {
	defaultSnapshotInterval := 24 * time.Hour
	defaultSnapshotRetention := 24 * time.Hour
	defaultL0Retention := litestream.DefaultL0Retention
	defaultL0RetentionCheckInterval := litestream.DefaultL0RetentionCheckInterval
	defaultShutdownSyncTimeout := litestream.DefaultShutdownSyncTimeout
	defaultShutdownSyncInterval := litestream.DefaultShutdownSyncInterval
	return Config{
		Levels: []*CompactionLevelConfig{
			{Interval: litestream.DefaultCompactionLevels[1].Interval},
			{Interval: litestream.DefaultCompactionLevels[2].Interval},
			{Interval: litestream.DefaultCompactionLevels[3].Interval},
		},
		Snapshot: SnapshotConfig{
			Interval:  &defaultSnapshotInterval,
			Retention: &defaultSnapshotRetention,
		},
		Socket:                   litestream.DefaultSocketConfig(),
		L0Retention:              &defaultL0Retention,
		L0RetentionCheckInterval: &defaultL0RetentionCheckInterval,
		ShutdownTimeout:          30 * time.Second,
		ShutdownSyncTimeout:      &defaultShutdownSyncTimeout,
		ShutdownSyncInterval:     &defaultShutdownSyncInterval,
	}
}

// Validate returns an error if config contains invalid settings.
func (c *Config) Validate() error {
	// Validate snapshot intervals
	if c.Snapshot.Interval != nil && *c.Snapshot.Interval <= 0 {
		return &ConfigValidationError{
			Err:   ErrInvalidSnapshotInterval,
			Field: "snapshot.interval",
			Value: *c.Snapshot.Interval,
		}
	}
	if c.Snapshot.Retention != nil && *c.Snapshot.Retention <= 0 {
		return &ConfigValidationError{
			Err:   ErrInvalidSnapshotRetention,
			Field: "snapshot.retention",
			Value: *c.Snapshot.Retention,
		}
	}
	if c.L0Retention != nil && *c.L0Retention < 0 {
		return &ConfigValidationError{
			Err:   ErrInvalidL0Retention,
			Field: "l0-retention",
			Value: *c.L0Retention,
		}
	}
	if c.L0RetentionCheckInterval != nil && *c.L0RetentionCheckInterval <= 0 {
		return &ConfigValidationError{
			Err:   ErrInvalidL0RetentionCheckInterval,
			Field: "l0-retention-check-interval",
			Value: *c.L0RetentionCheckInterval,
		}
	}
	if c.ShutdownSyncTimeout != nil && *c.ShutdownSyncTimeout < 0 {
		return &ConfigValidationError{
			Err:   ErrInvalidShutdownSyncTimeout,
			Field: "shutdown-sync-timeout",
			Value: *c.ShutdownSyncTimeout,
		}
	}
	if c.ShutdownSyncInterval != nil && *c.ShutdownSyncInterval <= 0 {
		return &ConfigValidationError{
			Err:   ErrInvalidShutdownSyncInterval,
			Field: "shutdown-sync-interval",
			Value: *c.ShutdownSyncInterval,
		}
	}

	// Validate global heartbeat settings
	if c.HeartbeatURL != "" && !isValidHeartbeatURL(c.HeartbeatURL) {
		return &ConfigValidationError{
			Err:   ErrInvalidHeartbeatURL,
			Field: "heartbeat-url",
			Value: c.HeartbeatURL,
		}
	}
	if c.HeartbeatInterval != nil && *c.HeartbeatInterval < litestream.MinHeartbeatInterval {
		return &ConfigValidationError{
			Err:   ErrInvalidHeartbeatInterval,
			Field: "heartbeat-interval",
			Value: *c.HeartbeatInterval,
		}
	}
	if c.HeartbeatProbeInterval != 0 && c.HeartbeatProbeInterval < litestream.MinHeartbeatInterval {
		return &ConfigValidationError{
			Err:   ErrInvalidHeartbeatProbeInterval,
			Field: "heartbeat-probe-interval",
			Value: c.HeartbeatProbeInterval,
		}
	}

	// Validate compaction level intervals
	for i, level := range c.Levels {
		if level.Interval <= 0 {
			return &ConfigValidationError{
				Err:   ErrInvalidCompactionInterval,
				Field: fmt.Sprintf("levels[%d].interval", i),
				Value: level.Interval,
			}
		}
	}

	// Validate database configs
	seenPaths := make(map[string]int) // cleaned path -> 1-based config index
	for idx, db := range c.DBs {
		// Validate that either path or dir is specified, but not both
		if db.Path != "" && db.Dir != "" {
			return fmt.Errorf("database config #%d: cannot specify both 'path' and 'dir'", idx+1)
		}
		if db.Path == "" && db.Dir == "" {
			return fmt.Errorf("database config #%d: must specify either 'path' or 'dir'", idx+1)
		}

		// Reject the same database path listed twice. The metadata directory is
		// derived from the path, so two entries would share it and race on the
		// same LTX temp files.
		if db.Path != "" {
			key := filepath.Clean(db.Path)
			if first, ok := seenPaths[key]; ok {
				return fmt.Errorf("database config #%d: duplicate path %q (already used by database config #%d); each database can be listed only once", idx+1, db.Path, first)
			}
			seenPaths[key] = idx + 1
		}

		// When using dir, pattern must be specified
		if db.Dir != "" && db.Pattern == "" {
			return fmt.Errorf("database config #%d: 'pattern' is required when using 'dir'", idx+1)
		}
		if db.Watch && db.Dir == "" {
			return fmt.Errorf("database config #%d: 'watch' can only be enabled with a directory", idx+1)
		}
		if db.MetaDir != nil && db.Dir == "" {
			return fmt.Errorf("database config #%d: 'meta-dir' can only be used with a directory", idx+1)
		}
		if db.MetaPath != nil && db.MetaDir != nil {
			return fmt.Errorf("database config #%d: cannot specify both 'meta-path' and 'meta-dir'", idx+1)
		}

		// Use path or dir for identifying the config in error messages
		dbIdentifier := db.Path
		if dbIdentifier == "" {
			dbIdentifier = db.Dir
		}

		if db.Snapshot.Interval != nil && *db.Snapshot.Interval <= 0 {
			return &ConfigValidationError{
				Err:   ErrInvalidSnapshotInterval,
				Field: fmt.Sprintf("dbs[%s].snapshot.interval", dbIdentifier),
				Value: *db.Snapshot.Interval,
			}
		}
		if db.Snapshot.Retention != nil && *db.Snapshot.Retention <= 0 {
			return &ConfigValidationError{
				Err:   ErrInvalidSnapshotRetention,
				Field: fmt.Sprintf("dbs[%s].snapshot.retention", dbIdentifier),
				Value: *db.Snapshot.Retention,
			}
		}

		// Validate sync intervals for replicas
		if db.Replica != nil && db.Replica.SyncInterval != nil && *db.Replica.SyncInterval <= 0 {
			return &ConfigValidationError{
				Err:   ErrInvalidSyncInterval,
				Field: fmt.Sprintf("dbs[%s].replica.sync-interval", dbIdentifier),
				Value: *db.Replica.SyncInterval,
			}
		}
		for i, replica := range db.Replicas {
			if replica.SyncInterval != nil && *replica.SyncInterval <= 0 {
				return &ConfigValidationError{
					Err:   ErrInvalidSyncInterval,
					Field: fmt.Sprintf("dbs[%s].replicas[%d].sync-interval", dbIdentifier, i),
					Value: *replica.SyncInterval,
				}
			}
		}
	}

	return nil
}

func (c *Config) warnSnapshotRetention() {
	warn := func(field string, snapshot SnapshotConfig) {
		if snapshot.Retention == nil {
			return
		}
		if snapshot.Interval != nil && *snapshot.Retention < *snapshot.Interval {
			slog.Warn("snapshot retention is shorter than snapshot interval",
				"field", field,
				"retention", *snapshot.Retention,
				"interval", *snapshot.Interval)
		}
		for i, level := range c.Levels {
			if *snapshot.Retention < level.Interval {
				slog.Warn("snapshot retention is shorter than compaction level interval",
					"field", field,
					"retention", *snapshot.Retention,
					"ltx_level", i+1,
					"interval", level.Interval)
			}
		}
	}
	warn("snapshot.retention", c.Snapshot)
	for _, db := range c.DBs {
		dbIdentifier := db.Path
		if dbIdentifier == "" {
			dbIdentifier = db.Dir
		}
		warn(fmt.Sprintf("dbs[%s].snapshot.retention", dbIdentifier), db.Snapshot)
	}
}

// CompactionLevels returns a full list of compaction levels include L0.
func (c *Config) CompactionLevels() litestream.CompactionLevels {
	levels := litestream.CompactionLevels{
		{Level: 0},
	}

	for i, lvl := range c.Levels {
		levels = append(levels, &litestream.CompactionLevel{
			Level:    i + 1,
			Interval: lvl.Interval,
		})
	}

	return levels
}

// DBConfig returns database configuration by path.
func (c *Config) DBConfig(configPath string) *DBConfig {
	for _, dbConfig := range c.DBs {
		if dbConfig.Path == configPath {
			return dbConfig
		}
	}
	return nil
}

// OpenConfigFile opens a configuration file and returns a reader.
// Expands the filename path if needed.
func OpenConfigFile(filename string) (io.ReadCloser, error) {
	// Expand filename, if necessary.
	filename, err := expand(filename)
	if err != nil {
		return nil, err
	}

	// Open configuration file.
	f, err := os.Open(filename)
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("%w: %s", ErrConfigFileNotFound, filename)
	} else if err != nil {
		return nil, err
	}

	return f, nil
}

// ReadConfigFile unmarshals config from filename. Expands path if needed.
// If expandEnv is true then environment variables are expanded in the config.
func ReadConfigFile(filename string, expandEnv bool) (Config, error) {
	f, err := OpenConfigFile(filename)
	if err != nil {
		return DefaultConfig(), err
	}
	defer f.Close()

	return ParseConfig(f, expandEnv)
}

// stdinConfigPath is the -config value that reads the configuration from STDIN.
const stdinConfigPath = "-"

// ReadConfig unmarshals config from configPath. If configPath is blank then the
// default config path is used. If configPath is "-" then config is read from STDIN.
// If expandEnv is true then environment variables are expanded in the config.
func ReadConfig(configPath string, expandEnv bool) (Config, error) {
	configPath, _ = resolveConfigPath(configPath)
	if configPath == stdinConfigPath {
		return ParseConfig(os.Stdin, expandEnv)
	}
	return ReadConfigFile(configPath, expandEnv)
}

// ReadConfigNoLog unmarshals config from configPath without modifying the
// global logger and refuses stdin ("-") so MCP handlers cannot consume
// protocol frames or mutate process-wide logging.
func ReadConfigNoLog(configPath string, expandEnv bool) (Config, error) {
	configPath, _ = resolveConfigPath(configPath)
	if configPath == stdinConfigPath {
		return DefaultConfig(), errors.New("stdin config (\"-\") is not supported in MCP mode")
	}
	f, err := OpenConfigFile(configPath)
	if err != nil {
		return DefaultConfig(), err
	}
	defer f.Close()

	return ParseConfigNoLog(f, expandEnv)
}

// ParseConfig unmarshals config from a reader.
// If expandEnv is true then environment variables are expanded in the config.
// With expansion enabled, ${VAR:-default} uses the literal default when VAR is
// unset or empty. Defaults may contain colons. Expansion is single-pass, and
// the first closing brace ends the expression. Nested expressions and the shell
// operators ${VAR-default} and ${VAR:+alt} are unsupported.
func ParseConfig(r io.Reader, expandEnv bool) (Config, error) {
	return parseConfig(r, expandEnv, true)
}

// ParseConfigNoLog unmarshals and validates config without initializing or
// redirecting the process-wide logger.
func ParseConfigNoLog(r io.Reader, expandEnv bool) (Config, error) {
	return parseConfig(r, expandEnv, false)
}

func expandConfigEnv(s string) string {
	return expandConfigEnvWithLookup(s, os.Getenv)
}

func expandConfigEnvWithLookup(s string, getenv func(string) string) string {
	return os.Expand(s, func(key string) string {
		// ${VAR:-default} takes the default when VAR is unset or empty,
		// as in a POSIX shell. os.Expand passes the whole "VAR:-default"
		// as the key, so it has to be split here.
		name, def, hasDefault := strings.Cut(key, ":-")
		if name == "" {
			return getenv(key)
		}
		if name == "PID" {
			return strconv.Itoa(os.Getpid())
		}
		value := getenv(name)
		if hasDefault && value == "" {
			return def
		}
		return value
	})
}

func parseConfig(r io.Reader, expandEnv, initLogging bool) (_ Config, err error) {
	config := DefaultConfig()

	// Read configuration.
	buf, err := io.ReadAll(r)
	if err != nil {
		return config, err
	}

	// Expand environment variables, if enabled.
	if expandEnv {
		buf = []byte(expandConfigEnv(string(buf)))
	}

	var raw struct {
		Snapshot        *SnapshotConfig `yaml:"snapshot"`
		ShutdownTimeout any             `yaml:"shutdown-timeout"`
	}
	if err := yaml.Unmarshal(buf, &raw); err != nil {
		return config, err
	}
	var rawKeys map[string]any
	if err := yaml.Unmarshal(buf, &rawKeys); err != nil {
		return config, err
	}
	_, mcpAuthTokenSet := rawKeys["mcp-auth-token"]
	globalSnapshotIntervalSet := raw.Snapshot != nil && raw.Snapshot.Interval != nil
	globalSnapshotRetentionSet := raw.Snapshot != nil && raw.Snapshot.Retention != nil

	// Save defaults before unmarshaling
	defaultSnapshotInterval := config.Snapshot.Interval
	defaultSnapshotRetention := config.Snapshot.Retention
	defaultL0Retention := config.L0Retention
	defaultL0RetentionCheckInterval := config.L0RetentionCheckInterval

	if err := yaml.Unmarshal(buf, &config); err != nil {
		return config, err
	}

	// Restore defaults if they were overwritten with nil by empty YAML sections
	if config.Snapshot.Interval == nil {
		config.Snapshot.Interval = defaultSnapshotInterval
	}
	if config.Snapshot.Retention == nil {
		config.Snapshot.Retention = defaultSnapshotRetention
	}
	if config.L0Retention == nil {
		config.L0Retention = defaultL0Retention
	}
	if config.L0RetentionCheckInterval == nil {
		config.L0RetentionCheckInterval = defaultL0RetentionCheckInterval
	}
	if err := config.applyDBSnapshotConfig(globalSnapshotIntervalSet, globalSnapshotRetentionSet); err != nil {
		return config, err
	}

	// Normalize paths.
	for _, dbConfig := range config.DBs {
		if dbConfig.Path == "" {
			continue
		}
		if dbConfig.Path, err = expand(dbConfig.Path); err != nil {
			return config, err
		}
	}

	// Propagate settings from global config to individual configs.
	config.propagateGlobalSettings()

	// Validate configuration
	if mcpAuthTokenSet {
		if err := validateMCPAuthToken(config.MCPAuthToken); err != nil {
			return config, fmt.Errorf("invalid mcp-auth-token: %w", err)
		}
	}
	if err := config.Validate(); err != nil {
		return config, err
	}

	if raw.ShutdownTimeout != nil {
		value, ok := raw.ShutdownTimeout.(string)
		timeout, err := time.ParseDuration(value)
		if !ok || err != nil || timeout <= 0 {
			if initLogging {
				slog.Warn("invalid shutdown-timeout; using default", "value", raw.ShutdownTimeout, "default", config.ShutdownTimeout)
			}
		} else {
			config.ShutdownTimeout = timeout
		}
	}

	if initLogging {
		// Configure logging.
		logOutput := os.Stdout
		if config.Logging.Stderr {
			logOutput = os.Stderr
		}
		if v := os.Getenv("LOG_LEVEL"); v != "" {
			config.Logging.Level = v
		}
		internal.InitLog(os.Stderr, config.Logging.Level, config.Logging.Type, config.Logging.Source)
		config.warnSnapshotRetention()
		if logOutput != os.Stderr {
			internal.InitLog(logOutput, config.Logging.Level, config.Logging.Type, config.Logging.Source)
		}

		// The lenient decode above silently drops keys that do not map to a Config
		// field, so a misspelled or nonexistent setting looks like it took effect.
		// Decode again in strict mode into a scratch value purely for diagnostics:
		// yaml.UnmarshalStrict reports both unrecognized and duplicate mapping keys.
		// These are warnings rather than errors so that existing deployments with a
		// stray key keep starting.
		var strictConfig Config
		if err := yaml.UnmarshalStrict(buf, &strictConfig); err != nil {
			var typeErr *yaml.TypeError
			if !errors.As(err, &typeErr) {
				return config, fmt.Errorf("strictly decode config: %w", err)
			}
			for _, detail := range typeErr.Errors {
				slog.Warn("configuration contains unrecognized or duplicate key", "detail", detail)
			}
		}
	}

	return config, nil
}

// CompactionLevelConfig the configuration for a single level of compaction.
type CompactionLevelConfig struct {
	Interval time.Duration `yaml:"interval"`
}

// DBConfig represents the configuration for a single database or directory of databases.
type DBConfig struct {
	Path               string         `yaml:"path"`
	Dir                string         `yaml:"dir"`       // Directory to scan for databases
	Pattern            string         `yaml:"pattern"`   // File pattern to match (e.g., "*.db", "*.sqlite")
	Recursive          bool           `yaml:"recursive"` // Scan subdirectories recursively
	Watch              bool           `yaml:"watch"`     // Enable directory monitoring for changes
	Snapshot           SnapshotConfig `yaml:"snapshot"`
	MetaPath           *string        `yaml:"meta-path"`
	MetaDir            *string        `yaml:"meta-dir"`
	MonitorInterval    *time.Duration `yaml:"monitor-interval"`
	CheckpointInterval *time.Duration `yaml:"checkpoint-interval"`
	BusyTimeout        *time.Duration `yaml:"busy-timeout"`
	MinCheckpointPageN *int           `yaml:"min-checkpoint-page-count"`
	TruncatePageN      *int           `yaml:"truncate-page-n"`
	MaxSyncWALBytes    *int64         `yaml:"max-sync-wal-bytes"`

	RestoreIfDBNotExists bool `yaml:"restore-if-db-not-exists"`

	Replica  *ReplicaConfig   `yaml:"replica"`
	Replicas []*ReplicaConfig `yaml:"replicas"` // Deprecated
}

// NewDBFromConfig instantiates a DB based on a configuration.
func NewDBFromConfig(dbc *DBConfig) (*litestream.DB, error) {
	if dbc.MetaDir != nil {
		return nil, fmt.Errorf("'meta-dir' can only be used with a directory")
	}

	configPath, err := expand(dbc.Path)
	if err != nil {
		return nil, err
	}

	// Initialize database with given path.
	db := litestream.NewDB(configPath)

	// Override default database settings if specified in configuration.
	if dbc.MetaPath != nil {
		expandedMetaPath, err := expand(*dbc.MetaPath)
		if err != nil {
			return nil, fmt.Errorf("failed to expand meta path: %w", err)
		}
		dbc.MetaPath = &expandedMetaPath
		db.SetMetaPath(expandedMetaPath)
	}
	if dbc.MonitorInterval != nil {
		db.MonitorInterval = *dbc.MonitorInterval
	}
	if dbc.CheckpointInterval != nil {
		db.CheckpointInterval = *dbc.CheckpointInterval
	}
	if dbc.BusyTimeout != nil {
		db.BusyTimeout = *dbc.BusyTimeout
	}
	if dbc.MinCheckpointPageN != nil {
		db.MinCheckpointPageN = *dbc.MinCheckpointPageN
	}
	if dbc.TruncatePageN != nil {
		db.TruncatePageN = *dbc.TruncatePageN
	}
	if dbc.MaxSyncWALBytes != nil {
		db.MaxSyncWALBytes = *dbc.MaxSyncWALBytes
	}

	// Instantiate and attach replica.
	// v0.3.x and before supported multiple replicas but that was dropped to
	// ensure there's a single remote data authority.
	switch {
	case dbc.Replica == nil && len(dbc.Replicas) == 0:
		return nil, fmt.Errorf("must specify replica for database")
	case dbc.Replica != nil && len(dbc.Replicas) > 0:
		return nil, fmt.Errorf("cannot specify 'replica' and 'replicas' on a database")
	case len(dbc.Replicas) > 1:
		return nil, fmt.Errorf("multiple replicas on a single database are no longer supported")
	}

	var rc *ReplicaConfig
	if dbc.Replica != nil {
		rc = dbc.Replica
	} else {
		rc = dbc.Replicas[0]
	}

	r, err := NewReplicaFromConfig(rc, db)
	if err != nil {
		return nil, err
	}
	db.Replica = r

	return db, nil
}

// newDBsFromConfig instantiates the databases for a configuration entry. A
// directory entry expands to every database found in the directory.
func newDBsFromConfig(dbc *DBConfig) ([]*litestream.DB, error) {
	if dbc.Dir != "" {
		return NewDBsFromDirectoryConfig(dbc)
	}
	db, err := NewDBFromConfig(dbc)
	if err != nil {
		return nil, err
	}
	return []*litestream.DB{db}, nil
}

// NewDBsFromDirectoryConfig scans a directory and creates DB instances for all SQLite databases found.
func NewDBsFromDirectoryConfig(dbc *DBConfig) ([]*litestream.DB, error) {
	if dbc.Dir == "" {
		return nil, fmt.Errorf("directory path is required for directory replication")
	}

	if dbc.Pattern == "" {
		return nil, fmt.Errorf("pattern is required for directory replication")
	}
	if dbc.MetaPath != nil && dbc.MetaDir != nil {
		return nil, fmt.Errorf("cannot specify both 'meta-path' and 'meta-dir'")
	}

	dirPath, err := expand(dbc.Dir)
	if err != nil {
		return nil, err
	}

	// Find all SQLite databases in the directory
	dbPaths, err := FindSQLiteDatabases(dirPath, dbc.Pattern, dbc.Recursive)
	if err != nil {
		return nil, fmt.Errorf("failed to scan directory %s: %w", dirPath, err)
	}

	if len(dbPaths) == 0 && !dbc.Watch {
		return nil, fmt.Errorf("no SQLite databases found in directory %s with pattern %s", dirPath, dbc.Pattern)
	}

	// Create DB instances for each found database
	var dbs []*litestream.DB
	metaPaths := make(map[string]string)

	for _, dbPath := range dbPaths {
		db, err := newDBFromDirectoryEntry(dbc, dirPath, dbPath)
		if err != nil {
			return nil, fmt.Errorf("failed to create DB for %s: %w", dbPath, err)
		}

		// Validate unique meta-path to prevent replication state corruption
		if mp := db.MetaPath(); mp != "" {
			if existingDB, exists := metaPaths[mp]; exists {
				return nil, fmt.Errorf("meta-path collision: databases %s and %s would share meta-path %s, causing replication state corruption", existingDB, dbPath, mp)
			}
			metaPaths[mp] = dbPath
		}

		dbs = append(dbs, db)
	}

	return dbs, nil
}

// newDBFromDirectoryEntry creates a DB instance for a database discovered via directory replication.
func newDBFromDirectoryEntry(dbc *DBConfig, dirPath, dbPath string) (*litestream.DB, error) {
	// Calculate relative path from directory root
	relPath, err := filepath.Rel(dirPath, dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to calculate relative path for %s: %w", dbPath, err)
	}

	// Create a copy of the config for the discovered database
	dbConfigCopy := *dbc
	dbConfigCopy.Path = dbPath
	dbConfigCopy.Dir = ""          // Clear dir field for individual DB
	dbConfigCopy.Pattern = ""      // Clear pattern field
	dbConfigCopy.Recursive = false // Clear recursive flag
	dbConfigCopy.Watch = false     // Individual DBs do not watch directories

	// Ensure every database discovered beneath a directory receives a unique
	// metadata path. Without this, all databases share the same meta-path and
	// clobber each other's replication state.
	switch {
	case dbc.MetaDir != nil:
		baseMetaDir, err := expand(*dbc.MetaDir)
		if err != nil {
			return nil, fmt.Errorf("failed to expand meta dir for %s: %w", dbPath, err)
		}
		metaPathCopy := filepath.Join(baseMetaDir, relPath+litestream.MetaDirSuffix)
		dbConfigCopy.MetaPath = &metaPathCopy
		dbConfigCopy.MetaDir = nil
	case dbc.MetaPath != nil:
		baseMetaPath, err := expand(*dbc.MetaPath)
		if err != nil {
			return nil, fmt.Errorf("failed to expand meta path for %s: %w", dbPath, err)
		}
		metaPathCopy := deriveMetaPathForDirectoryEntry(baseMetaPath, relPath)
		dbConfigCopy.MetaPath = &metaPathCopy
		dbConfigCopy.MetaDir = nil
	}

	// Deep copy replica config and make path unique per database.
	// This prevents all databases from writing to the same replica path.
	if dbc.Replica != nil {
		replicaCopy, err := cloneReplicaConfigWithRelativePath(dbc.Replica, relPath)
		if err != nil {
			return nil, fmt.Errorf("failed to configure replica for %s: %w", dbPath, err)
		}
		dbConfigCopy.Replica = replicaCopy
	}

	// Also handle deprecated 'replicas' array field.
	if len(dbc.Replicas) > 0 {
		dbConfigCopy.Replicas = make([]*ReplicaConfig, len(dbc.Replicas))
		for i, replica := range dbc.Replicas {
			replicaCopy, err := cloneReplicaConfigWithRelativePath(replica, relPath)
			if err != nil {
				return nil, fmt.Errorf("failed to configure replica %d for %s: %w", i, dbPath, err)
			}
			dbConfigCopy.Replicas[i] = replicaCopy
		}
	}

	return NewDBFromConfig(&dbConfigCopy)
}

// cloneReplicaConfigWithRelativePath returns a copy of the replica configuration with the
// database-relative path appended to either the replica path or URL, depending on how the
// replica was configured.
func cloneReplicaConfigWithRelativePath(base *ReplicaConfig, relPath string) (*ReplicaConfig, error) {
	if base == nil {
		return nil, nil
	}

	replicaCopy := *base
	relPath = filepath.ToSlash(relPath)
	if relPath == "" || relPath == "." {
		return &replicaCopy, nil
	}

	if replicaCopy.URL != "" {
		u, err := url.Parse(replicaCopy.URL)
		if err != nil {
			return nil, fmt.Errorf("parse replica url: %w", err)
		}
		appendRelativePathToURL(u, relPath)
		replicaCopy.URL = u.String()
		return &replicaCopy, nil
	}

	switch base.ReplicaType() {
	case "file":
		relOSPath := filepath.FromSlash(relPath)
		if replicaCopy.Path != "" {
			replicaCopy.Path = filepath.Join(replicaCopy.Path, relOSPath)
		} else {
			replicaCopy.Path = relOSPath
		}
	default:
		// Normalize to forward slashes for cloud/object storage backends.
		basePath := filepath.ToSlash(replicaCopy.Path)
		if basePath != "" {
			replicaCopy.Path = path.Join(basePath, relPath)
		} else {
			replicaCopy.Path = relPath
		}
	}

	return &replicaCopy, nil
}

// deriveMetaPathForDirectoryEntry returns a unique metadata directory for a
// database discovered through directory replication by appending the database's
// relative path and the standard Litestream suffix to the configured base path.
func deriveMetaPathForDirectoryEntry(basePath, relPath string) string {
	relPath = filepath.Clean(relPath)
	if relPath == "." || relPath == "" {
		return basePath
	}

	relDir, relFile := filepath.Split(relPath)
	if relFile == "" || relFile == "." {
		return filepath.Join(basePath, relPath)
	}

	metaDirName := "." + relFile + litestream.MetaDirSuffix
	return filepath.Join(basePath, relDir, metaDirName)
}

// appendRelativePathToURL appends relPath to the URL's path component, ensuring
// the result remains rooted and uses forward slashes.
func appendRelativePathToURL(u *url.URL, relPath string) {
	cleanRel := strings.TrimPrefix(relPath, "/")
	if cleanRel == "" || cleanRel == "." {
		return
	}

	basePath := u.Path
	var joined string
	if basePath == "" {
		joined = cleanRel
	} else {
		joined = path.Join(basePath, cleanRel)
	}

	joined = "/" + strings.TrimPrefix(joined, "/")
	u.Path = joined
}

// FindSQLiteDatabases recursively finds all SQLite database files in a directory.
// Exported for testing.
func FindSQLiteDatabases(dir string, pattern string, recursive bool) ([]string, error) {
	var dbPaths []string

	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		// Skip directories unless recursive
		if info.IsDir() {
			if !recursive && path != dir {
				return filepath.SkipDir
			}
			return nil
		}

		// Check if file matches pattern
		matched, err := filepath.Match(pattern, filepath.Base(path))
		if err != nil {
			return err
		}
		if !matched {
			return nil
		}

		// Check if it's a SQLite database
		if IsSQLiteDatabase(path) {
			dbPaths = append(dbPaths, path)
		}

		return nil
	})

	return dbPaths, err
}

// IsSQLiteDatabase checks if a file is a SQLite database by reading its header.
// Exported for testing.
func IsSQLiteDatabase(path string) bool {
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()

	// SQLite files start with "SQLite format 3\x00"
	header := make([]byte, 16)
	if _, err := file.Read(header); err != nil {
		return false
	}

	return string(header) == "SQLite format 3\x00"
}

// ByteSize is a custom type for parsing byte sizes from YAML.
// It supports both SI units (KB, MB, GB using base 1000) and IEC units
// (KiB, MiB, GiB using base 1024) as well as short forms (K, M, G).
type ByteSize int64

// UnmarshalYAML implements yaml.Unmarshaler for ByteSize.
func (b *ByteSize) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}

	size, err := ParseByteSize(s)
	if err != nil {
		return err
	}
	*b = ByteSize(size)
	return nil
}

// ParseByteSize parses a byte size string using github.com/dustin/go-humanize.
// Supports both SI units (KB=1000, MB=1000², etc.) and IEC units (KiB=1024, MiB=1024², etc.).
// Examples: "1MB", "5MiB", "1.5GB", "100B", "1024KB"
func ParseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty size string")
	}

	// Use go-humanize to parse the byte size string
	bytes, err := humanize.ParseBytes(s)
	if err != nil {
		return 0, fmt.Errorf("invalid size format: %w", err)
	}

	// Check that the value fits in int64
	if bytes > math.MaxInt64 {
		return 0, fmt.Errorf("size %d exceeds maximum allowed value (%d)", bytes, int64(math.MaxInt64))
	}

	return int64(bytes), nil
}

// ReplicaSettings contains settings shared across replica configurations.
// These can be set globally in Config or per-replica in ReplicaConfig.
type ReplicaSettings struct {
	SyncInterval       *time.Duration `yaml:"sync-interval"`
	ValidationInterval *time.Duration `yaml:"validation-interval"`

	// Maximum L0 files to upload in a single monitor sync run.
	// Set to zero to process all pending L0 files in one run.
	MaxSyncLTXFiles *int `yaml:"max-sync-ltx-files"`

	// If true, automatically reset local state when LTX errors are detected.
	// This allows recovery from corrupted/missing LTX files by forcing a fresh sync.
	// Disabled by default to prevent silent data loss scenarios.
	AutoRecover *bool `yaml:"auto-recover"`

	// S3 settings
	AccessKeyID         string    `yaml:"access-key-id"`
	SecretAccessKey     string    `yaml:"secret-access-key"`
	Region              string    `yaml:"region"`
	Bucket              string    `yaml:"bucket"`
	Endpoint            string    `yaml:"endpoint"`
	ForcePathStyle      *bool     `yaml:"force-path-style"`
	SignPayload         *bool     `yaml:"sign-payload"`
	SignAcceptEncoding  *bool     `yaml:"sign-accept-encoding"`
	RequireContentMD5   *bool     `yaml:"require-content-md5"`
	PutObjectContentMD5 *bool     `yaml:"put-object-content-md5"`
	SkipVerify          bool      `yaml:"skip-verify"`
	CAFile              string    `yaml:"ca-file"`
	StorageClass        string    `yaml:"storage-class"`
	PartSize            *ByteSize `yaml:"part-size"`
	Concurrency         *int      `yaml:"concurrency"`

	// S3 Server-Side Encryption (SSE-C: Customer-provided keys)
	SSECustomerAlgorithm string `yaml:"sse-customer-algorithm"`
	SSECustomerKey       string `yaml:"sse-customer-key"`
	SSECustomerKeyPath   string `yaml:"sse-customer-key-path"`

	// S3 Server-Side Encryption (SSE-KMS: AWS Key Management Service)
	SSEKMSKeyID string `yaml:"sse-kms-key-id"`

	// ABS settings
	AccountName string `yaml:"account-name"`
	AccountKey  string `yaml:"account-key"`
	SASToken    string `yaml:"sas-token"`

	// SFTP settings
	Host             string `yaml:"host"`
	User             string `yaml:"user"`
	Password         string `yaml:"password"`
	KeyPath          string `yaml:"key-path"`
	ConcurrentWrites *bool  `yaml:"concurrent-writes"`
	HostKey          string `yaml:"host-key"`

	// WebDAV settings
	WebDAVURL      string `yaml:"webdav-url"`
	WebDAVUsername string `yaml:"webdav-username"`
	WebDAVPassword string `yaml:"webdav-password"`

	// NATS settings
	JWT           string         `yaml:"jwt"`
	Seed          string         `yaml:"seed"`
	Creds         string         `yaml:"creds"`
	NKey          string         `yaml:"nkey"`
	Username      string         `yaml:"username"`
	Token         string         `yaml:"token"`
	TLS           *bool          `yaml:"tls"`
	RootCAs       []string       `yaml:"root-cas"`
	ClientCert    string         `yaml:"client-cert"`
	ClientKey     string         `yaml:"client-key"`
	MaxReconnects *int           `yaml:"max-reconnects"`
	ReconnectWait *time.Duration `yaml:"reconnect-wait"`
	Timeout       *time.Duration `yaml:"timeout"`

	// Encryption identities and recipients
	Age struct {
		Identities []string `yaml:"identities"`
		Recipients []string `yaml:"recipients"`
	} `yaml:"age"`
}

// SetDefaults merges default settings from src into the current ReplicaSettings.
// Individual settings override defaults when already set.
func (rs *ReplicaSettings) SetDefaults(src *ReplicaSettings) {
	if src == nil {
		return
	}

	// Timing settings
	if rs.SyncInterval == nil && src.SyncInterval != nil {
		rs.SyncInterval = src.SyncInterval
	}
	if rs.ValidationInterval == nil && src.ValidationInterval != nil {
		rs.ValidationInterval = src.ValidationInterval
	}
	if rs.MaxSyncLTXFiles == nil && src.MaxSyncLTXFiles != nil {
		rs.MaxSyncLTXFiles = src.MaxSyncLTXFiles
	}

	// Recovery settings
	if rs.AutoRecover == nil && src.AutoRecover != nil {
		rs.AutoRecover = src.AutoRecover
	}

	// S3 settings
	if rs.AccessKeyID == "" {
		rs.AccessKeyID = src.AccessKeyID
	}
	if rs.SecretAccessKey == "" {
		rs.SecretAccessKey = src.SecretAccessKey
	}
	if rs.Region == "" {
		rs.Region = src.Region
	}
	if rs.Bucket == "" {
		rs.Bucket = src.Bucket
	}
	if rs.Endpoint == "" {
		rs.Endpoint = src.Endpoint
	}
	if rs.ForcePathStyle == nil {
		rs.ForcePathStyle = src.ForcePathStyle
	}
	if rs.SignPayload == nil {
		rs.SignPayload = src.SignPayload
	}
	if rs.SignAcceptEncoding == nil {
		rs.SignAcceptEncoding = src.SignAcceptEncoding
	}
	if rs.RequireContentMD5 == nil {
		rs.RequireContentMD5 = src.RequireContentMD5
	}
	if rs.PutObjectContentMD5 == nil {
		rs.PutObjectContentMD5 = src.PutObjectContentMD5
	}
	if src.SkipVerify {
		rs.SkipVerify = true
	}
	if rs.CAFile == "" {
		rs.CAFile = src.CAFile
	}
	if rs.StorageClass == "" {
		rs.StorageClass = src.StorageClass
	}

	// S3 SSE settings
	if rs.SSECustomerAlgorithm == "" {
		rs.SSECustomerAlgorithm = src.SSECustomerAlgorithm
	}
	if rs.SSECustomerKey == "" {
		rs.SSECustomerKey = src.SSECustomerKey
	}
	if rs.SSECustomerKeyPath == "" {
		rs.SSECustomerKeyPath = src.SSECustomerKeyPath
	}
	if rs.SSEKMSKeyID == "" {
		rs.SSEKMSKeyID = src.SSEKMSKeyID
	}

	// ABS settings
	if rs.AccountName == "" {
		rs.AccountName = src.AccountName
	}
	if rs.AccountKey == "" {
		rs.AccountKey = src.AccountKey
	}
	if rs.SASToken == "" {
		rs.SASToken = src.SASToken
	}

	// SFTP settings
	if rs.Host == "" {
		rs.Host = src.Host
	}
	if rs.User == "" {
		rs.User = src.User
	}
	if rs.Password == "" {
		rs.Password = src.Password
	}
	if rs.KeyPath == "" {
		rs.KeyPath = src.KeyPath
	}
	if rs.ConcurrentWrites == nil {
		rs.ConcurrentWrites = src.ConcurrentWrites
	}

	// NATS settings
	if rs.JWT == "" {
		rs.JWT = src.JWT
	}
	if rs.Seed == "" {
		rs.Seed = src.Seed
	}
	if rs.Creds == "" {
		rs.Creds = src.Creds
	}
	if rs.NKey == "" {
		rs.NKey = src.NKey
	}
	if rs.Username == "" {
		rs.Username = src.Username
	}
	if rs.Token == "" {
		rs.Token = src.Token
	}
	if rs.TLS == nil {
		rs.TLS = src.TLS
	}
	if len(rs.RootCAs) == 0 {
		rs.RootCAs = src.RootCAs
	}
	if rs.ClientCert == "" {
		rs.ClientCert = src.ClientCert
	}
	if rs.ClientKey == "" {
		rs.ClientKey = src.ClientKey
	}
	if rs.MaxReconnects == nil {
		rs.MaxReconnects = src.MaxReconnects
	}
	if rs.ReconnectWait == nil {
		rs.ReconnectWait = src.ReconnectWait
	}
	if rs.Timeout == nil {
		rs.Timeout = src.Timeout
	}

	// Age encryption settings
	if len(rs.Age.Identities) == 0 {
		rs.Age.Identities = src.Age.Identities
	}
	if len(rs.Age.Recipients) == 0 {
		rs.Age.Recipients = src.Age.Recipients
	}
}

// ReplicaConfig represents the configuration for a single replica in a database.
type ReplicaConfig struct {
	ReplicaSettings `yaml:",inline"`

	Type string `yaml:"type"` // "file", "s3"
	Name string `yaml:"name"` // Deprecated
	Path string `yaml:"path"`
	URL  string `yaml:"url"`
}

// NewReplicaFromConfig instantiates a replica for a DB based on a config.
func NewReplicaFromConfig(c *ReplicaConfig, db *litestream.DB) (_ *litestream.Replica, err error) {
	// Ensure user did not specify URL in path.
	if litestream.IsURL(c.Path) {
		return nil, fmt.Errorf("replica path cannot be a url, please use the 'url' field instead: %s", c.Path)
	}

	// Reject age encryption configuration as it's currently non-functional.
	// Age encryption support was removed during the LTX storage layer refactor
	// and has not been reimplemented. Accepting this config would silently
	// write plaintext data to remote storage instead of encrypted data.
	// See: https://github.com/benbjohnson/litestream/issues/790
	if len(c.Age.Identities) > 0 || len(c.Age.Recipients) > 0 {
		return nil, fmt.Errorf("age encryption is not currently supported, if you need encryption please revert back to Litestream v0.3.x")
	}

	// Build replica.
	r := litestream.NewReplica(db)
	if v := c.SyncInterval; v != nil {
		r.SyncInterval = *v
	}
	if v := c.MaxSyncLTXFiles; v != nil {
		r.MaxSyncLTXFiles = *v
	}
	if v := c.AutoRecover; v != nil {
		r.AutoRecoverEnabled = *v
	}

	// Build and set client on replica.
	switch c.ReplicaType() {
	case "file":
		if r.Client, err = newFileReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "s3":
		if r.Client, err = NewS3ReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "gs":
		if r.Client, err = newGSReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "abs":
		if r.Client, err = newABSReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "sftp":
		if r.Client, err = newSFTPReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "webdav":
		if r.Client, err = newWebDAVReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "nats":
		if r.Client, err = newNATSReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	case "oss":
		if r.Client, err = newOSSReplicaClientFromConfig(c, r); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown replica type in config: %q", c.ReplicaType())
	}

	r.Client.SetLogger(r.Logger())

	return r, nil
}

// newFileReplicaClientFromConfig returns a new instance of file.ReplicaClient built from config.
func newFileReplicaClientFromConfig(c *ReplicaConfig, r *litestream.Replica) (_ *file.ReplicaClient, err error) {
	// Ensure URL & path are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for file replica")
	}

	// Parse configPath from URL, if specified.
	configPath, legacyPath := c.Path, ""
	if c.URL != "" {
		if configPath, legacyPath, err = litestream.ParseFileReplicaURL(c.URL); err != nil {
			return nil, err
		}
	}

	// Ensure path is set explicitly or derived from URL field.
	if configPath == "" {
		return nil, fmt.Errorf("file replica path required")
	}

	// Expand home prefix and return absolute path.
	if configPath, err = expand(configPath); err != nil {
		return nil, err
	}

	if legacyPath != "" {
		if legacyPath, err = expand(legacyPath); err != nil {
			return nil, err
		}
		logger := slog.Default()
		if r != nil && r.DB() != nil {
			logger = r.DB().Logger
		}
		logger = logger.With("replica", file.ReplicaClientType)
		if configPath, err = litestream.ResolveLegacyFileReplicaPath(logger, configPath, legacyPath); err != nil {
			return nil, err
		}
	}

	// Instantiate replica and apply time fields, if set.
	client := file.NewReplicaClient(configPath)
	client.Replica = r
	return client, nil
}

// NewS3ReplicaClientFromConfig returns a new instance of s3.ReplicaClient built from config.
// Exported for testing.
func NewS3ReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *s3.ReplicaClient, err error) {
	// Ensure URL & constituent parts are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for s3 replica")
	} else if c.URL != "" && c.Bucket != "" {
		return nil, fmt.Errorf("cannot specify url & bucket for s3 replica")
	}

	bucket, configPath := c.Bucket, c.Path
	region, endpoint, skipVerify := c.Region, c.Endpoint, c.SkipVerify
	caFile := c.CAFile
	storageClass := c.StorageClass
	putObjectContentMD5 := false
	signSetting := newBoolSetting(true)
	if v := c.SignPayload; v != nil {
		signSetting.Set(*v)
	}
	signAcceptEncodingSetting := newBoolSetting(true)
	if v := c.SignAcceptEncoding; v != nil {
		signAcceptEncodingSetting.Set(*v)
	}
	requireSetting := newBoolSetting(true)
	if v := c.RequireContentMD5; v != nil {
		requireSetting.Set(*v)
	}

	// Use path style if an endpoint is explicitly set. This works because the
	// only service to not use path style is AWS which does not use an endpoint.
	forcePathStyle := (endpoint != "")
	forcePathStyleSet := c.ForcePathStyle != nil
	if v := c.ForcePathStyle; v != nil {
		forcePathStyle = *v
	}

	// Apply settings from URL, if specified.
	var (
		endpointWasSet         bool
		usignPayload           bool
		usignPayloadSet        bool
		usignAcceptEncoding    bool
		usignAcceptEncodingSet bool
		urequireContentMD5     bool
		urequireContentMD5Set  bool
		ucaFile                string
		ustorageClass          string
		upartSize              int64
		upartSizeSet           bool
		uconcurrency           int64
		uconcurrencySet        bool
	)
	if endpoint != "" {
		endpointWasSet = true
	}

	if c.URL != "" {
		_, host, upath, query, _, err := litestream.ParseReplicaURLWithQuery(c.URL)
		if err != nil {
			return nil, err
		}

		var (
			ubucket         string
			uregion         string
			uendpoint       string
			uforcePathStyle bool
		)

		if strings.HasPrefix(host, "arn:") {
			ubucket = host
			uregion = litestream.RegionFromS3ARN(host)
		} else {
			ubucket, uregion, uendpoint, uforcePathStyle = s3.ParseHost(host)
			if litestream.IsNeonEndpoint(uendpoint) && (endpoint != "" || query.Get("endpoint") != "") {
				ubucket, uregion, uendpoint, uforcePathStyle = host, "", "", false
			}
		}

		// Override with query parameters if provided
		if qEndpoint := query.Get("endpoint"); qEndpoint != "" {
			// Ensure endpoint has a scheme (defaults to https:// for cloud, http:// for local)
			qEndpoint, _ = litestream.EnsureEndpointScheme(qEndpoint)
			uendpoint = qEndpoint
			// Default to path style for custom endpoints unless explicitly set to false
			if query.Get("forcePathStyle") != "false" {
				uforcePathStyle = true
			}
			endpointWasSet = true
		}
		if qRegion := query.Get("region"); qRegion != "" {
			uregion = qRegion
		}
		if v, ok := litestream.BoolQueryValue(query, "forcePathStyle", "force-path-style"); ok {
			uforcePathStyle = v
			forcePathStyleSet = true
		}
		if qSkipVerify := query.Get("skipVerify"); qSkipVerify != "" {
			skipVerify = qSkipVerify == "true"
		}
		if v := query.Get("caFile"); v != "" {
			ucaFile = v
		} else if v := query.Get("ca-file"); v != "" {
			ucaFile = v
		}
		if v, ok := litestream.BoolQueryValue(query, "signPayload", "sign-payload"); ok {
			usignPayload = v
			usignPayloadSet = true
		}
		if v, ok := litestream.BoolQueryValue(query, "signAcceptEncoding", "sign-accept-encoding"); ok {
			usignAcceptEncoding = v
			usignAcceptEncodingSet = true
		}
		if v, ok := litestream.BoolQueryValue(query, "requireContentMD5", "require-content-md5"); ok {
			urequireContentMD5 = v
			urequireContentMD5Set = true
		}
		if v, ok := litestream.BoolQueryValue(query, "putObjectContentMD5", "put-object-content-md5"); ok {
			putObjectContentMD5 = v
		}
		if v := query.Get("storageClass"); v != "" {
			ustorageClass = v
		} else if v := query.Get("storage-class"); v != "" {
			ustorageClass = v
		}
		if v, ok, err := litestream.IntQueryValue(query, "partSize", "part-size"); err != nil {
			return nil, err
		} else if ok {
			upartSize = v
			upartSizeSet = true
		}
		if v, ok, err := litestream.IntQueryValue(query, "concurrency"); err != nil {
			return nil, err
		} else if ok {
			uconcurrency = v
			uconcurrencySet = true
		}

		// Only apply URL parts to field that have not been overridden.
		if configPath == "" {
			configPath = upath
		}
		if bucket == "" {
			bucket = ubucket
		}
		if region == "" {
			region = uregion
		}
		if endpoint == "" {
			endpoint = uendpoint
		}
		if caFile == "" {
			caFile = ucaFile
		}
		if storageClass == "" {
			storageClass = ustorageClass
		}
		if c.ForcePathStyle == nil && !forcePathStyle {
			forcePathStyle = uforcePathStyle
		}
		if !signSetting.set && usignPayloadSet {
			signSetting.Set(usignPayload)
		}
		if !signAcceptEncodingSetting.set && usignAcceptEncodingSet {
			signAcceptEncodingSetting.Set(usignAcceptEncoding)
		}
		if !requireSetting.set && urequireContentMD5Set {
			requireSetting.Set(urequireContentMD5)
		}
	}

	// Ensure required settings are set.
	if bucket == "" {
		return nil, fmt.Errorf("bucket required for s3 replica")
	}

	// Detect S3-compatible provider endpoints for applying appropriate defaults.
	// These providers require specific settings to work correctly with AWS SDK v2.
	isHetzner := litestream.IsHetznerEndpoint(endpoint)
	isTigris := litestream.IsTigrisEndpoint(endpoint)
	if !isTigris && !endpointWasSet && litestream.IsTigrisEndpoint(c.Endpoint) {
		isTigris = true
	}
	isDigitalOcean := litestream.IsDigitalOceanEndpoint(endpoint)
	isBackblaze := litestream.IsBackblazeEndpoint(endpoint)
	isFilebase := litestream.IsFilebaseEndpoint(endpoint)
	isScaleway := litestream.IsScalewayEndpoint(endpoint)
	isMinIO := litestream.IsMinIOEndpoint(endpoint)
	isCloudflareR2 := litestream.IsCloudflareR2Endpoint(endpoint)
	isSupabase := litestream.IsSupabaseEndpoint(endpoint)
	isNeon := litestream.IsNeonEndpoint(endpoint)

	// Apply provider-specific defaults for S3-compatible providers.
	// These settings ensure compatibility with each provider's S3 implementation.
	if isTigris {
		// Tigris: requires signed payloads, no MD5
		signSetting.ApplyDefault(true)
		requireSetting.ApplyDefault(false)
	}
	if isHetzner || isDigitalOcean || isBackblaze || isFilebase || isScaleway || isCloudflareR2 || isMinIO || isSupabase || isNeon {
		// All these providers require signed payloads (don't support UNSIGNED-PAYLOAD)
		signSetting.ApplyDefault(true)
	}
	if !forcePathStyleSet {
		// Filebase, Backblaze B2, MinIO, Supabase, and Neon require path-style URLs
		if isFilebase || isBackblaze || isMinIO || isSupabase || isNeon {
			forcePathStyle = true
		}
	}

	if caFile != "" {
		expanded, err := expand(caFile)
		if err != nil {
			return nil, fmt.Errorf("cannot expand ca-file path %q: %w", caFile, err)
		}
		caFile = expanded
	}

	// Build replica.
	client := s3.NewReplicaClient()
	client.AccessKeyID = c.AccessKeyID
	client.SecretAccessKey = c.SecretAccessKey
	client.Bucket = bucket
	client.Path = configPath
	client.Region = region
	client.Endpoint = endpoint
	client.ForcePathStyle = forcePathStyle
	client.SkipVerify = skipVerify
	client.CAFile = caFile
	client.StorageClass = storageClass

	client.SignPayload = signSetting.value
	client.SignAcceptEncoding = signAcceptEncodingSetting.value
	client.RequireContentMD5 = requireSetting.value
	client.PutObjectContentMD5 = putObjectContentMD5
	if v := c.PutObjectContentMD5; v != nil {
		client.PutObjectContentMD5 = *v
	}

	if isCloudflareR2 {
		client.Concurrency = s3.DefaultR2Concurrency
	}
	if isTigris {
		client.Concurrency = s3.DefaultTigrisConcurrency
		client.PartSize = s3.DefaultTigrisPartSize
	}

	// Apply upload configuration from URL query, then config overrides.
	if upartSizeSet {
		client.PartSize = upartSize
	}
	if uconcurrencySet {
		client.Concurrency = int(uconcurrency)
	}
	if c.PartSize != nil {
		client.PartSize = int64(*c.PartSize)
	}
	if c.Concurrency != nil {
		client.Concurrency = *c.Concurrency
	}

	// Apply SSE-C configuration if specified.
	if c.SSECustomerKey != "" || c.SSECustomerKeyPath != "" {
		client.SSECustomerAlgorithm = c.SSECustomerAlgorithm
		if client.SSECustomerAlgorithm == "" {
			client.SSECustomerAlgorithm = "AES256"
		}

		// Read key from file if path is specified, otherwise use direct value.
		if c.SSECustomerKeyPath != "" {
			keyPath := c.SSECustomerKeyPath
			// Expand ~ to home directory
			if strings.HasPrefix(keyPath, "~") {
				home, err := os.UserHomeDir()
				if err != nil {
					return nil, fmt.Errorf("cannot expand home directory for sse-customer-key-path: %w", err)
				}
				keyPath = home + keyPath[1:]
			}
			keyData, err := os.ReadFile(keyPath)
			if err != nil {
				return nil, fmt.Errorf("cannot read sse-customer-key-path %q: %w", c.SSECustomerKeyPath, err)
			}
			client.SSECustomerKey = strings.TrimSpace(string(keyData))
		} else {
			client.SSECustomerKey = c.SSECustomerKey
		}
	}

	// Apply SSE-KMS configuration if specified.
	if c.SSEKMSKeyID != "" {
		client.SSEKMSKeyID = c.SSEKMSKeyID
	}

	return client, nil
}

// newGSReplicaClientFromConfig returns a new instance of gs.ReplicaClient built from config.
func newGSReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *gs.ReplicaClient, err error) {
	// Ensure URL & constituent parts are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for gs replica")
	} else if c.URL != "" && c.Bucket != "" {
		return nil, fmt.Errorf("cannot specify url & bucket for gs replica")
	}

	bucket, configPath := c.Bucket, c.Path

	// Apply settings from URL, if specified.
	if c.URL != "" {
		_, uhost, upath, err := litestream.ParseReplicaURL(c.URL)
		if err != nil {
			return nil, err
		}

		// Only apply URL parts to field that have not been overridden.
		if configPath == "" {
			configPath = upath
		}
		if bucket == "" {
			bucket = uhost
		}
	}

	// Ensure required settings are set.
	if bucket == "" {
		return nil, fmt.Errorf("bucket required for gs replica")
	}

	// Build replica.
	client := gs.NewReplicaClient()
	client.Bucket = bucket
	client.Path = configPath
	return client, nil
}

// newABSReplicaClientFromConfig returns a new instance of abs.ReplicaClient built from config.
func newABSReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *abs.ReplicaClient, err error) {
	// Ensure URL & constituent parts are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for abs replica")
	} else if c.URL != "" && c.Bucket != "" {
		return nil, fmt.Errorf("cannot specify url & bucket for abs replica")
	}

	// Build replica.
	client := abs.NewReplicaClient()
	client.AccountName = c.AccountName
	client.AccountKey = c.AccountKey
	client.SASToken = c.SASToken
	client.Bucket = c.Bucket
	client.Path = c.Path
	client.Endpoint = c.Endpoint

	// Apply settings from URL, if specified.
	if c.URL != "" {
		u, err := url.Parse(c.URL)
		if err != nil {
			return nil, err
		}

		if client.AccountName == "" && u.User != nil {
			client.AccountName = u.User.Username()
		}
		if client.Bucket == "" {
			client.Bucket = u.Host
		}
		if client.Path == "" {
			client.Path = strings.TrimPrefix(path.Clean(u.Path), "/")
		}
	}

	// Ensure required settings are set.
	if client.Bucket == "" {
		return nil, fmt.Errorf("bucket required for abs replica")
	}

	return client, nil
}

// newSFTPReplicaClientFromConfig returns a new instance of sftp.ReplicaClient built from config.
func newSFTPReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *sftp.ReplicaClient, err error) {
	// Ensure URL & constituent parts are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for sftp replica")
	} else if c.URL != "" && c.Host != "" {
		return nil, fmt.Errorf("cannot specify url & host for sftp replica")
	}

	host, user, password, path := c.Host, c.User, c.Password, c.Path

	// Apply settings from URL, if specified.
	if c.URL != "" {
		u, err := url.Parse(c.URL)
		if err != nil {
			return nil, err
		}

		// Only apply URL parts to field that have not been overridden.
		if host == "" {
			host = u.Host
		}
		if user == "" && u.User != nil {
			user = u.User.Username()
		}
		if password == "" && u.User != nil {
			password, _ = u.User.Password()
		}
		if path == "" {
			path = u.Path
		}
	}

	// Ensure required settings are set.
	if host == "" {
		return nil, fmt.Errorf("host required for sftp replica")
	} else if user == "" {
		return nil, fmt.Errorf("user required for sftp replica")
	}

	// Build replica.
	client := sftp.NewReplicaClient()
	client.Host = host
	client.User = user
	client.Password = password
	client.Path = path
	client.KeyPath = c.KeyPath
	client.HostKey = c.HostKey

	// Set concurrent writes if specified, otherwise use default (true)
	if c.ConcurrentWrites != nil {
		client.ConcurrentWrites = *c.ConcurrentWrites
	}

	return client, nil
}

// newWebDAVReplicaClientFromConfig returns a new instance of webdav.ReplicaClient built from config.
func newWebDAVReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *webdav.ReplicaClient, err error) {
	// Ensure URL & constituent parts are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for webdav replica")
	} else if c.URL != "" && c.WebDAVURL != "" {
		return nil, fmt.Errorf("cannot specify url & webdav-url for webdav replica")
	}

	webdavURL, username, password, path := c.WebDAVURL, c.WebDAVUsername, c.WebDAVPassword, c.Path

	// Apply settings from URL, if specified.
	if c.URL != "" {
		u, err := url.Parse(c.URL)
		if err != nil {
			return nil, err
		}

		// Build WebDAV URL from scheme and host
		scheme := "http"
		if u.Scheme == "webdavs" {
			scheme = "https"
		}
		if webdavURL == "" && u.Host != "" {
			webdavURL = fmt.Sprintf("%s://%s", scheme, u.Host)
		}

		// Extract credentials from URL
		if username == "" && u.User != nil {
			username = u.User.Username()
		}
		if password == "" && u.User != nil {
			password, _ = u.User.Password()
		}
		if path == "" {
			path = u.Path
		}
	}

	// Ensure required settings are set.
	if webdavURL == "" {
		return nil, fmt.Errorf("webdav-url required for webdav replica")
	}

	// Build replica.
	client := webdav.NewReplicaClient()
	client.URL = webdavURL
	client.Username = username
	client.Password = password
	client.Path = path
	if c.Timeout != nil {
		client.Timeout = *c.Timeout
	}

	return client, nil
}

// newNATSReplicaClientFromConfig returns a new instance of nats.ReplicaClient built from config.
func newNATSReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *nats.ReplicaClient, err error) {
	// Parse URL if provided to extract bucket name and server URL
	var url, bucket string
	if c.URL != "" {
		scheme, host, bucketPath, err := litestream.ParseReplicaURL(c.URL)
		if err != nil {
			return nil, fmt.Errorf("invalid NATS URL: %w", err)
		}
		if scheme != "nats" {
			return nil, fmt.Errorf("invalid scheme for NATS replica: %s", scheme)
		}

		// Reconstruct URL without bucket path
		if host != "" {
			url = fmt.Sprintf("nats://%s", host)
		}

		// Extract bucket name from path
		if bucketPath != "" {
			bucket = strings.Trim(bucketPath, "/")
		}
	}

	// Use bucket from config if not extracted from URL
	if bucket == "" {
		bucket = c.Bucket
	}

	// Ensure required settings are set
	if bucket == "" {
		return nil, fmt.Errorf("bucket required for NATS replica")
	}

	// Validate TLS configuration
	// Both client cert and key must be specified together
	if (c.ClientCert != "") != (c.ClientKey != "") {
		return nil, fmt.Errorf("client-cert and client-key must both be specified for mutual TLS authentication")
	}

	// Build replica client
	client := nats.NewReplicaClient()
	client.URL = url
	client.BucketName = bucket

	// Set authentication options
	client.JWT = c.JWT
	client.Seed = c.Seed
	client.Creds = c.Creds
	client.NKey = c.NKey
	client.Username = c.Username
	client.Password = c.Password
	client.Token = c.Token

	// Set TLS options
	if c.TLS != nil {
		client.TLS = *c.TLS
	}
	client.RootCAs = c.RootCAs
	client.ClientCert = c.ClientCert
	client.ClientKey = c.ClientKey

	// Set connection options with defaults
	if c.MaxReconnects != nil {
		client.MaxReconnects = *c.MaxReconnects
	}
	if c.ReconnectWait != nil {
		client.ReconnectWait = *c.ReconnectWait
	}
	if c.Timeout != nil {
		client.Timeout = *c.Timeout
	}

	return client, nil
}

// newOSSReplicaClientFromConfig returns a new instance of oss.ReplicaClient built from config.
func newOSSReplicaClientFromConfig(c *ReplicaConfig, _ *litestream.Replica) (_ *oss.ReplicaClient, err error) {
	// Ensure URL & constituent parts are not both specified.
	if c.URL != "" && c.Path != "" {
		return nil, fmt.Errorf("cannot specify url & path for oss replica")
	} else if c.URL != "" && c.Bucket != "" {
		return nil, fmt.Errorf("cannot specify url & bucket for oss replica")
	}

	bucket, configPath := c.Bucket, c.Path
	region, endpoint := c.Region, c.Endpoint

	// Apply settings from URL, if specified.
	if c.URL != "" {
		_, host, upath, err := litestream.ParseReplicaURL(c.URL)
		if err != nil {
			return nil, err
		}

		var (
			ubucket string
			uregion string
		)

		ubucket, uregion, _ = oss.ParseHost(host)

		// Only apply URL parts to fields that have not been overridden.
		if configPath == "" {
			configPath = upath
		}
		if bucket == "" {
			bucket = ubucket
		}
		if region == "" {
			region = uregion
		}
	}

	// Ensure required settings are set.
	if bucket == "" {
		return nil, fmt.Errorf("bucket required for oss replica")
	}

	// Build replica client.
	client := oss.NewReplicaClient()
	client.AccessKeyID = c.AccessKeyID
	client.AccessKeySecret = c.SecretAccessKey
	client.Bucket = bucket
	client.Path = configPath
	client.Region = region
	client.Endpoint = endpoint

	// Apply upload configuration if specified.
	if c.PartSize != nil {
		client.PartSize = int64(*c.PartSize)
	}
	if c.Concurrency != nil {
		client.Concurrency = *c.Concurrency
	}

	return client, nil
}

// applyLitestreamEnv copies "LITESTREAM" prefixed environment variables to
// their AWS counterparts as the "AWS" prefix can be confusing when using a
// non-AWS S3-compatible service. It returns which AWS variables were copied.
func applyLitestreamEnv() copiedLitestreamEnv {
	var copied copiedLitestreamEnv
	if v, ok := os.LookupEnv("LITESTREAM_ACCESS_KEY_ID"); ok {
		if _, ok := os.LookupEnv("AWS_ACCESS_KEY_ID"); !ok {
			os.Setenv("AWS_ACCESS_KEY_ID", v)
			copied.accessKeyID = true
		}
	}
	if v, ok := os.LookupEnv("LITESTREAM_SECRET_ACCESS_KEY"); ok {
		if _, ok := os.LookupEnv("AWS_SECRET_ACCESS_KEY"); !ok {
			os.Setenv("AWS_SECRET_ACCESS_KEY", v)
			copied.secretAccessKey = true
		}
	}
	return copied
}

type boolSetting struct {
	value bool
	set   bool
}

func newBoolSetting(defaultValue bool) boolSetting {
	return boolSetting{value: defaultValue}
}

func (s *boolSetting) Set(value bool) {
	s.value = value
	s.set = true
}

func (s *boolSetting) ApplyDefault(value bool) {
	if !s.set {
		s.value = value
	}
}

// ReplicaType returns the type based on the type field or extracted from the URL.
func (c *ReplicaConfig) ReplicaType() string {
	if replicaType := litestream.ReplicaTypeFromURL(c.URL); replicaType != "" {
		return replicaType
	} else if c.Type != "" {
		return c.Type
	}
	return "file"
}

// DefaultConfigPath returns the default config path.
func DefaultConfigPath() string {
	path, _ := resolveConfigPath("")
	return path
}

// resolveConfigPath returns the config path to read for flagPath and reports
// whether it was explicitly selected by the flag or by LITESTREAM_CONFIG.
func resolveConfigPath(flagPath string) (path string, explicit bool) {
	if flagPath != "" {
		return flagPath, true
	}
	if v := os.Getenv("LITESTREAM_CONFIG"); v != "" {
		return v, true
	}
	return defaultConfigPath, false
}

func registerConfigFlag(fs *flag.FlagSet) (configPath *string, noExpandEnv *bool) {
	return fs.String("config", "", "config path, or \"-\" to read from stdin"),
		fs.Bool("no-expand-env", false, "do not expand env vars in config")
}

// isValidHeartbeatURL checks if the URL is a valid HTTP or HTTPS URL.
func isValidHeartbeatURL(u string) bool {
	return strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://")
}

// expand returns an absolute path for s.
// It also strips SQLite connection string prefixes (sqlite://, sqlite3://).
func expand(s string) (string, error) {
	// Strip SQLite connection string prefixes if present.
	s = StripSQLitePrefix(s)

	// Just expand to absolute path if there is no home directory prefix.
	rest, ok := strings.CutPrefix(s, "~")
	if !ok || (rest != "" && !os.IsPathSeparator(rest[0])) {
		return filepath.Abs(s)
	}

	// Look up home directory.
	u, err := user.Current()
	if err != nil {
		return "", err
	} else if u.HomeDir == "" {
		return "", fmt.Errorf("cannot expand path %s, no home directory available", s)
	}

	// Return path with tilde replaced by the home directory.
	if rest == "" {
		return u.HomeDir, nil
	}
	return filepath.Join(u.HomeDir, filepath.FromSlash(rest[1:])), nil
}

// StripSQLitePrefix removes SQLite connection string prefixes (sqlite://, sqlite3://)
// from the given path. This allows users to use standard connection string formats
// across their tooling while Litestream extracts just the file path.
func StripSQLitePrefix(s string) string {
	if len(s) < 9 || s[0] != 's' {
		return s
	}
	for _, prefix := range []string{"sqlite3://", "sqlite://"} {
		if after, ok := strings.CutPrefix(s, prefix); ok {
			return after
		}
	}
	return s
}

// txidVar allows the flag package to parse index flags as hex-formatted TXIDs
type txidVar ltx.TXID

// Ensure type implements interface.
var _ flag.Value = (*txidVar)(nil)

// String returns an 8-character hexadecimal value.
func (v *txidVar) String() string {
	return ltx.TXID(*v).String()
}

// Set parses s into an integer from a hexadecimal value.
func (v *txidVar) Set(s string) error {
	txID, err := ltx.ParseTXID(s)
	if err != nil {
		return fmt.Errorf("invalid txid format")
	}
	*v = txidVar(txID)
	return nil
}

// levelAll is a sentinel value indicating all compaction levels should be shown.
const levelAll = -1

// levelVar allows the flag package to parse compaction level flags.
// Accepts integers 0-9 or "all" for all levels.
type levelVar int

var _ flag.Value = (*levelVar)(nil)

func (v *levelVar) String() string {
	if *v == levelAll {
		return "all"
	}
	return strconv.Itoa(int(*v))
}

func (v *levelVar) Set(s string) error {
	if s == "all" {
		*v = levelAll
		return nil
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("invalid level: must be 0-%d or \"all\"", litestream.SnapshotLevel)
	}
	if n < 0 || n > litestream.SnapshotLevel {
		return fmt.Errorf("level must be between 0 and %d", litestream.SnapshotLevel)
	}
	*v = levelVar(n)
	return nil
}
