package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/mattn/go-shellwords"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
)

// RestoreCommand represents a command to restore a database from a backup.
type RestoreCommand struct {
	signalChanFn func() <-chan os.Signal
	restoreFn    func(context.Context, *litestream.Replica, litestream.RestoreOptions) error
}

// Run executes the command.
func (c *RestoreCommand) Run(ctx context.Context, args []string) (err error) {
	opt := litestream.NewRestoreOptions()

	fs := flag.NewFlagSet("litestream-restore", flag.ContinueOnError)
	configPath, noExpandEnv := registerConfigFlag(fs)
	execFlag := fs.String("exec", "", "execute subcommand")
	fs.StringVar(&opt.OutputPath, "o", "", "output path")
	fs.Var((*txidVar)(&opt.TXID), "txid", "transaction ID")
	fs.IntVar(&opt.Parallelism, "parallelism", opt.Parallelism, "deprecated; accepted for compatibility but has no effect")
	ifDBNotExists := fs.Bool("if-db-not-exists", false, "")
	ifReplicaExists := fs.Bool("if-replica-exists", false, "")
	timestampStr := fs.String("timestamp", "", "timestamp")
	dryRun := fs.Bool("dry-run", false, "print restore plan without writing")
	force := fs.Bool("force", false, "overwrite existing output database")
	jsonOutput := fs.Bool("json", false, "output raw JSON")
	fs.BoolVar(&opt.Follow, "f", false, "follow mode")
	fs.DurationVar(&opt.FollowInterval, "follow-interval", opt.FollowInterval, "polling interval for follow mode")
	fs.DurationVar(&opt.FollowLockTimeout, "follow-lock-timeout", opt.FollowLockTimeout, "maximum wait for database locks in follow mode")
	integrityCheck := fs.String("integrity-check", "none", "post-restore integrity check: none, quick, or full")
	fs.Usage = c.Usage
	if err := fs.Parse(args); err != nil {
		return err
	} else if fs.NArg() == 0 || fs.Arg(0) == "" {
		return &usageError{
			message: "database path or replica URL required",
			hint:    "litestream restore -o /path/to/db s3://bucket/prefix",
		}
	} else if fs.NArg() > 1 {
		return fmt.Errorf("too many arguments")
	} else if opt.FollowLockTimeout <= 0 {
		return fmt.Errorf("-follow-lock-timeout must be positive")
	}

	logOutput := os.Stdout
	if *jsonOutput {
		logOutput = os.Stderr
	}
	internal.InitLog(logOutput, "INFO", "text", false)
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "parallelism" {
			slog.Warn("-parallelism is deprecated and has no effect; accepted for compatibility only")
		}
	})

	switch *integrityCheck {
	case "none":
		opt.IntegrityCheck = litestream.IntegrityCheckNone
	case "quick":
		opt.IntegrityCheck = litestream.IntegrityCheckQuick
	case "full":
		opt.IntegrityCheck = litestream.IntegrityCheckFull
	default:
		return fmt.Errorf("invalid -integrity-check value: %s", *integrityCheck)
	}
	// Parse timestamp, if specified.
	if *timestampStr != "" {
		if opt.Timestamp, err = time.Parse(time.RFC3339, *timestampStr); err != nil {
			return errors.New("invalid -timestamp, must specify in ISO 8601 format (e.g. 2000-01-01T00:00:00Z)")
		}
	}

	var execArgs []string
	if *execFlag != "" {
		execArgs, err = shellwords.Parse(*execFlag)
		if err != nil {
			return fmt.Errorf("cannot parse exec command: %w", err)
		}
		if len(execArgs) == 0 {
			return fmt.Errorf("exec command is empty")
		}

		// -exec always implies follow mode.
		opt.Follow = true
	}

	if opt.TXID != 0 && !opt.Timestamp.IsZero() {
		return fmt.Errorf("cannot specify index & timestamp to restore")
	}
	if opt.Follow && opt.TXID != 0 {
		return fmt.Errorf("cannot use follow mode with -txid")
	}
	if opt.Follow && !opt.Timestamp.IsZero() {
		return fmt.Errorf("cannot use follow mode with -timestamp")
	}
	if *dryRun && opt.Follow {
		return fmt.Errorf("cannot use -dry-run with -f")
	}

	var (
		cancel           context.CancelFunc
		waitDone         chan struct{}
		execErr          error
		cmd              *exec.Cmd
		signaled         bool
		forwardedSignals []os.Signal
		forcedShutdown   bool
		mu               sync.Mutex
	)

	if opt.Follow {
		var ch <-chan os.Signal
		if c.signalChanFn != nil {
			ch = c.signalChanFn()
		} else {
			sigCh := signalChan()
			defer signal.Stop(sigCh)
			ch = sigCh
		}
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()

		go func() {
			signalCount := 0
			for {
				select {
				case sig := <-ch:
					signalCount++
					mu.Lock()
					signaled = true
					c := cmd
					if c != nil && c.Process != nil {
						forwardedSignals = append(forwardedSignals, sig)
					}
					if c == nil || signalCount > 1 {
						if c != nil {
							forcedShutdown = true
						}
						cancel()
					}
					mu.Unlock()

					if c != nil && c.Process != nil {
						if err := c.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
							slog.Warn("cannot signal exec process", "error", err)
						}
					}
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	if len(execArgs) > 0 {
		opt.OnRestored = func() error {
			mu.Lock()
			if signaled || ctx.Err() != nil {
				mu.Unlock()
				return context.Canceled
			}
			c := exec.CommandContext(ctx, execArgs[0], execArgs[1:]...)
			c.Env = os.Environ()
			c.Stdout = logOutput
			c.Stderr = os.Stderr
			if err := c.Start(); err != nil {
				mu.Unlock()
				return fmt.Errorf("cannot start exec command: %w", err)
			}

			cmd = c
			waitDone = make(chan struct{})
			mu.Unlock()

			go func() {
				err := c.Wait()
				mu.Lock()
				execErr = err
				close(waitDone)
				mu.Unlock()
				cancel()
			}()

			return nil
		}
	}

	// Determine replica to restore from.
	var r *litestream.Replica
	if litestream.IsURL(fs.Arg(0)) {
		if *configPath != "" {
			return fmt.Errorf("cannot specify a replica URL and the -config flag")
		}
		if r, err = c.loadFromURL(ctx, fs.Arg(0), *ifDBNotExists, &opt); errors.Is(err, errSkipDBExists) {
			slog.Info("database already exists, skipping")
			return nil
		} else if *ifReplicaExists && !*dryRun && errors.Is(err, litestream.ErrTxNotAvailable) {
			slog.Info("no matching backups found")
			return nil
		} else if err != nil {
			mu.Lock()
			s := signaled
			mu.Unlock()
			if s && isOnlyCanceledError(err) {
				return nil
			}
			return err
		}
	} else {
		if r, err = c.loadFromConfig(ctx, fs.Arg(0), *configPath, !*noExpandEnv, *ifDBNotExists, &opt); errors.Is(err, errSkipDBExists) {
			slog.Info("database already exists, skipping")
			return nil
		} else if err != nil {
			return err
		}
	}

	if *dryRun {
		plan, err := c.dryRunPlan(ctx, fs.Arg(0), r, opt)
		if errors.Is(err, litestream.ErrTxNotAvailable) {
			return fmt.Errorf("no matching backup files available: %w", err)
		} else if err != nil {
			return err
		}
		if *jsonOutput {
			output, err := json.MarshalIndent(plan, "", "  ")
			if err != nil {
				return fmt.Errorf("failed to format response: %w", err)
			}
			fmt.Println(string(output))
			return nil
		}
		c.printDryRunPlan(plan)
		return nil
	}

	var result RestoreResult
	if c.restoreFn != nil {
		err = c.restoreFn(ctx, r, opt)
	} else {
		result, err = c.restoreToOutput(ctx, r, opt, *integrityCheck, *force)
	}
	if errors.Is(err, litestream.ErrTxNotAvailable) {
		if *ifReplicaExists {
			slog.Info("no matching backups found")
			return nil
		}
		return fmt.Errorf("no matching backup files available: %w", err)
	}

	if len(execArgs) > 0 {
		if err != nil && cancel != nil {
			cancel()
		}

		mu.Lock()
		ch := waitDone
		mu.Unlock()
		if ch != nil {
			<-ch
		}

		mu.Lock()
		e := execErr
		s := signaled
		forwarded := append([]os.Signal(nil), forwardedSignals...)
		forced := forcedShutdown
		mu.Unlock()

		onlyCanceled := isOnlyCanceledError(err)
		if err != nil && !onlyCanceled {
			return err
		}

		if e != nil {
			if isExpectedExecSignalExit(e, forwarded, forced) {
				return nil
			}
			return e
		}

		if onlyCanceled && (s || ch != nil) {
			return nil
		}
	}

	if err != nil {
		if opt.Follow {
			mu.Lock()
			s := signaled
			mu.Unlock()
			if s && isOnlyCanceledError(err) {
				return nil
			}
		}
		return err
	}
	if *jsonOutput {
		output, err := json.MarshalIndent(result, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to format response: %w", err)
		}
		fmt.Println(string(output))
	}
	return nil
}

type RestorePlan struct {
	Source     string            `json:"source"`
	TargetPath string            `json:"target_path"`
	Replica    string            `json:"replica"`
	MinTXID    string            `json:"min_txid"`
	MaxTXID    string            `json:"max_txid"`
	Files      []RestorePlanFile `json:"files"`
}

type RestorePlanFile struct {
	Level     int    `json:"level"`
	Name      string `json:"name"`
	MinTXID   string `json:"min_txid"`
	MaxTXID   string `json:"max_txid"`
	Size      int64  `json:"size"`
	Timestamp string `json:"timestamp"`
}

type RestoreResult struct {
	DBPath         string `json:"db_path"`
	Replica        string `json:"replica"`
	TXID           string `json:"txid"`
	DurationMS     int64  `json:"duration_ms"`
	IntegrityCheck string `json:"integrity_check"`
}

func (c *RestoreCommand) dryRunPlan(ctx context.Context, source string, r *litestream.Replica, opt litestream.RestoreOptions) (RestorePlan, error) {
	if opt.Follow {
		return RestorePlan{}, fmt.Errorf("cannot use -dry-run with -f")
	}

	// Automatic/timestamp restores can fall back to legacy v0.3 backups on
	// mixed replicas. Refuse to emit an LTX-only preview when legacy backups
	// exist unless an explicit TXID selects LTX.
	if opt.TXID == 0 {
		if v3Client, ok := r.Client.(litestream.ReplicaClientV3); ok {
			gens, err := v3Client.GenerationsV3(ctx)
			if err != nil {
				return RestorePlan{}, fmt.Errorf("check legacy v0.3 generations: %w", err)
			}
			if len(gens) > 0 {
				return RestorePlan{}, errors.New("restore preview is not supported when legacy v0.3 backups are present without an explicit txid")
			}
		}
	}

	infos, err := litestream.CalcRestorePlan(ctx, r.Client, opt.TXID, opt.Timestamp, r.Logger())
	if err != nil {
		return RestorePlan{}, err
	}
	if len(infos) == 0 {
		return RestorePlan{}, litestream.ErrTxNotAvailable
	}

	plan := RestorePlan{
		Source:     source,
		TargetPath: opt.OutputPath,
		Replica:    r.Client.Type(),
		MinTXID:    infos[0].MinTXID.String(),
		MaxTXID:    infos[len(infos)-1].MaxTXID.String(),
		Files:      make([]RestorePlanFile, 0, len(infos)),
	}
	for _, info := range infos {
		plan.Files = append(plan.Files, RestorePlanFile{
			Level:     info.Level,
			Name:      ltx.FormatFilename(info.MinTXID, info.MaxTXID),
			MinTXID:   info.MinTXID.String(),
			MaxTXID:   info.MaxTXID.String(),
			Size:      info.Size,
			Timestamp: info.CreatedAt.Format(time.RFC3339),
		})
	}
	return plan, nil
}

func (c *RestoreCommand) printDryRunPlan(plan RestorePlan) {
	fmt.Println("Restore plan:")
	fmt.Printf("  source: %s\n", plan.Source)
	fmt.Printf("  target: %s\n", plan.TargetPath)
	fmt.Printf("  replica: %s\n", plan.Replica)
	fmt.Printf("  txid range: %s - %s\n", plan.MinTXID, plan.MaxTXID)
	fmt.Println()
	fmt.Println("Files to fetch:")

	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "level\tfile\tmin_txid\tmax_txid\tsize\ttimestamp")
	for _, file := range plan.Files {
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%d\t%s\n",
			file.Level,
			file.Name,
			file.MinTXID,
			file.MaxTXID,
			file.Size,
			file.Timestamp,
		)
	}
}

func (c *RestoreCommand) restore(ctx context.Context, r *litestream.Replica, opt litestream.RestoreOptions, integrityCheck string) (RestoreResult, error) {
	start := time.Now()
	txid, err := r.RestoreWithTXID(ctx, opt)
	if err != nil {
		return RestoreResult{}, err
	}
	result := RestoreResult{
		DBPath:         opt.OutputPath,
		Replica:        r.Client.Type(),
		DurationMS:     time.Since(start).Milliseconds(),
		IntegrityCheck: integrityCheck,
	}
	if txid != 0 {
		result.TXID = txid.String()
	}
	return result, nil
}

func (c *RestoreCommand) restoreToOutput(ctx context.Context, r *litestream.Replica, opt litestream.RestoreOptions, integrityCheck string, force bool) (_ RestoreResult, err error) {
	if opt.Follow {
		return c.restore(ctx, r, opt, integrityCheck)
	}
	path := opt.OutputPath
	exists, sidecars, err := checkRestoreOutput(path, force)
	if err != nil {
		return RestoreResult{}, err
	}
	if !exists && len(sidecars) == 0 {
		return c.restore(ctx, r, opt, integrityCheck)
	}

	// Stage beside the destination so the completed database can replace it by rename.
	parent := filepath.Dir(path)
	dir, err := os.MkdirTemp(parent, ".litestream-restore-*")
	if err != nil {
		return RestoreResult{}, fmt.Errorf("create restore staging directory: %w", err)
	}
	var movedSidecars []string
	published := false
	defer func() {
		keepStaging := false
		if !published {
			for _, sidecar := range movedSidecars {
				saved := filepath.Join(dir, "previous"+sidecar[len(path):])
				if rollbackErr := os.Rename(saved, sidecar); rollbackErr != nil {
					err = errors.Join(err, fmt.Errorf("put back original SQLite sidecar %q: %w", saved, rollbackErr))
					keepStaging = true
				}
			}
		}
		if !keepStaging {
			if cleanupErr := os.RemoveAll(dir); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("remove restore staging directory: %w", cleanupErr))
			}
		}
	}()

	opt.OutputPath = filepath.Join(dir, "restored.db")
	result, err := c.restore(ctx, r, opt, integrityCheck)
	if err != nil {
		return RestoreResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return RestoreResult{}, err
	}
	// Recheck the destination after the download and integrity check.
	_, sidecars, err = checkRestoreOutput(path, force)
	if err != nil {
		return RestoreResult{}, err
	}
	for _, sidecar := range sidecars {
		if err := os.Rename(sidecar, filepath.Join(dir, "previous"+sidecar[len(path):])); err != nil {
			return RestoreResult{}, fmt.Errorf("move existing SQLite sidecar: %w", err)
		}
		movedSidecars = append(movedSidecars, sidecar)
	}
	if err := os.Rename(opt.OutputPath, path); err != nil {
		return RestoreResult{}, fmt.Errorf("replace restore output: %w", err)
	}
	published = true
	if err := internal.FsyncDir(parent); err != nil {
		return RestoreResult{}, fmt.Errorf("sync restore output dir: %w", err)
	}
	result.DBPath = path
	return result, nil
}

func checkRestoreOutput(path string, force bool) (exists bool, sidecars []string, err error) {
	info, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		return false, nil, fmt.Errorf("cannot access output path: %w", err)
	}
	if info != nil {
		if info.IsDir() {
			return false, nil, fmt.Errorf("cannot restore, output path is a directory: %s", path)
		}
		if info.Size() > 0 && !force {
			return false, nil, fmt.Errorf("cannot restore, output path already exists and is not empty: %s. Use -force to overwrite", path)
		}
	}

	for _, sidecarPath := range []string{path + "-wal", path + "-shm", path + "-journal"} {
		if info, err := os.Lstat(sidecarPath); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return false, nil, fmt.Errorf("cannot access SQLite sidecar path: %w", err)
		} else if info.IsDir() {
			return false, nil, fmt.Errorf("cannot restore, SQLite sidecar path is a directory: %s", sidecarPath)
		} else if !force {
			return false, nil, fmt.Errorf("cannot restore, SQLite sidecar path already exists: %s. Use -force to overwrite", sidecarPath)
		}
		sidecars = append(sidecars, sidecarPath)
	}
	return info != nil, sidecars, nil
}

func isExpectedExecSignalExit(err error, forwarded []os.Signal, forced bool) bool {
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		return false
	}
	return matchesExpectedExecSignal(exitErr, forwarded, forced)
}

// isOnlyCanceledError reports whether every leaf in err matches context.Canceled.
// Unlike errors.Is, this does not match when cancellation is joined with a real
// cleanup, unlock, or TXID-write failure.
func isOnlyCanceledError(err error) bool {
	for err != nil {
		switch wrapped := err.(type) {
		case interface{ Unwrap() []error }:
			causes := wrapped.Unwrap()
			if len(causes) == 0 {
				return false
			}
			for _, cause := range causes {
				if !isOnlyCanceledError(cause) {
					return false
				}
			}
			return true
		case interface{ Unwrap() error }:
			err = wrapped.Unwrap()
		default:
			return errors.Is(err, context.Canceled)
		}
	}
	return false
}

// loadFromURL creates a replica & updates the restore options from a replica URL.
func (c *RestoreCommand) loadFromURL(ctx context.Context, replicaURL string, ifDBNotExists bool, opt *litestream.RestoreOptions) (*litestream.Replica, error) {
	if opt.OutputPath == "" {
		return nil, &usageError{
			message: "-o is required when restoring from a replica URL",
			hint:    fmt.Sprintf("litestream restore -o /path/to/db %s", replicaURL),
		}
	}

	// Exit successfully if the output file already exists.
	if _, err := os.Stat(opt.OutputPath); !os.IsNotExist(err) && ifDBNotExists {
		return nil, errSkipDBExists
	}

	syncInterval := litestream.DefaultSyncInterval
	r, err := NewReplicaFromConfig(&ReplicaConfig{
		URL: replicaURL,
		ReplicaSettings: ReplicaSettings{
			SyncInterval: &syncInterval,
		},
	}, nil)
	if err != nil {
		return nil, err
	}
	_, err = r.CalcRestoreTarget(ctx, *opt)
	return r, err
}

// loadFromConfig returns a replica & updates the restore options from a DB reference.
func (c *RestoreCommand) loadFromConfig(_ context.Context, dbPath, configPath string, expandEnv, ifDBNotExists bool, opt *litestream.RestoreOptions) (*litestream.Replica, error) {
	// Load configuration.
	config, err := ReadConfig(configPath, expandEnv)
	if err != nil {
		return nil, err
	}

	// Lookup database from configuration file by path.
	if dbPath, err = expand(dbPath); err != nil {
		return nil, err
	}
	dbConfig := config.DBConfig(dbPath)
	if dbConfig == nil {
		return nil, fmt.Errorf("database not found in config: %s", dbPath)
	}
	db, err := NewDBFromConfig(dbConfig)
	if err != nil {
		return nil, err
	}

	// Restore into original database path if not specified.
	if opt.OutputPath == "" {
		opt.OutputPath = dbPath
	}

	// Exit successfully if the output file already exists.
	if _, err := os.Stat(opt.OutputPath); !os.IsNotExist(err) && ifDBNotExists {
		return nil, errSkipDBExists
	}

	return db.Replica, nil
}

// Usage prints the help screen to STDOUT.
func (c *RestoreCommand) Usage() {
	fmt.Printf(`
The restore command recovers a database from a previous snapshot and WAL.

Usage:

	litestream restore [arguments] DB_PATH

	litestream restore [arguments] REPLICA_URL

Arguments:

	-config PATH
	    Specifies the configuration file. Use "-" to read from standard input.
	    Defaults to %s

	-no-expand-env
	    Disables environment variable expansion in configuration file.

	-txid TXID
	    Restore up to a specific hex-encoded transaction ID (inclusive).
	    Defaults to use the highest available transaction.

	-timestamp TIMESTAMP
	    Restore to a specific point-in-time.
	    Defaults to use the latest available backup.

	-o PATH
	    Output path of the restored database.
	    Defaults to original DB path.

	-if-db-not-exists
	    Returns exit code of 0 if the database already exists.

	-if-replica-exists
	    Returns exit code of 0 if no backups found.

	-dry-run
	    Print the restore plan and exit without writing a database.

	-force
	    Replace an existing output database and clear its SQLite sidecar files
	    after restoring and running any requested integrity check.
	    Required to remove sidecar files even when the output database is absent.

	-json
	    Output raw JSON summary on successful restore.

	-f
	    Follow mode. After restoring, continuously poll for and apply
	    new changes. Similar to tail -f. The restored database should
	    only be opened in read-only mode by consumers.
	    Follow exits with an error if applying updates fails or database
	    locks cannot be acquired within -follow-lock-timeout.
	    Keep read transactions short and use DELETE journal mode on the replica.
	    WAL connections can retain locks until closed, even between queries.
	    Cannot be used with -txid or -timestamp.

	-follow-interval DURATION
	    Polling interval for follow mode.
	    Defaults to 1s.

	-follow-lock-timeout DURATION
	    Maximum wait for SQLite database locks in follow mode.
	    Defaults to 5s.

	-exec CMD
	    Executes a subcommand after initial restore completes.
	    This flag implies -f and litestream exits when the child exits.

	-parallelism NUM
	    Deprecated. Accepted for compatibility but has no effect in 0.5.x.
	    Logs a warning when explicitly set.

	-integrity-check MODE
	    Run a post-restore integrity check on the database.
	    MODE is one of: none, quick, full.
	    Defaults to none.


Examples:

	# Restore latest replica for database to original location.
	$ litestream restore /path/to/db

	# Restore latest replica using configuration from standard input.
	$ cat /path/to/litestream.yml | litestream restore -config - /path/to/db

	# Restore replica for database to a given point in time.
	$ litestream restore -timestamp 2020-01-01T00:00:00Z /path/to/db

	# Restore latest replica for database to new /tmp directory
	$ litestream restore -o /tmp/db /path/to/db

	# Restore database from S3 replica URL.
	$ litestream restore -o /tmp/db s3://mybucket/db

	# Preview restore plan without writing a database.
	$ litestream restore -dry-run -o /tmp/db s3://mybucket/db

	# Continuously restore (follow) a database from a replica.
	$ litestream restore -f -o /tmp/read-replica.db s3://mybucket/db

	# Restore in follow mode and run a subprocess.
	$ litestream restore -exec "my-app --readonly" -o /tmp/read-replica.db s3://mybucket/db

`[1:],
		DefaultConfigPath(),
	)
}

var errSkipDBExists = errors.New("database already exists, skipping")
