package litestream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/internal"
)

// DefaultCompactionMaxSourceFiles is the default maximum number of sources per compaction file.
const DefaultCompactionMaxSourceFiles = 128

// Compactor handles compaction and retention for LTX files.
// It operates solely through the ReplicaClient interface, making it
// suitable for both DB (with local file caching) and VFS (remote-only).
type Compactor struct {
	client              ReplicaClient
	logger              *slog.Logger
	snapshotTransitions snapshotTransitionLog

	// MaxSourceFiles is the target maximum number of source files merged into one
	// destination file; overlapping L1+ sources may join the current batch so
	// splitting never leaves a hole. When more are pending, Compact writes several
	// destination files in sequence. Zero or less means no limit.
	MaxSourceFiles int

	// VerifyCompaction enables post-compaction TXID consistency verification.
	// When enabled, verifies that files at the destination level have
	// contiguous TXID ranges after each compaction. Disabled by default.
	VerifyCompaction bool

	// RetentionEnabled controls whether Litestream actively deletes old files
	// during retention enforcement. When false, cloud provider lifecycle
	// policies handle retention instead. Local file cleanup still occurs.
	RetentionEnabled bool

	// SpillDir, when set, lets the ltx encoder spill the output page index of
	// a very large compaction to a temp file in that directory instead of
	// holding it in memory (ltx#96). DB sets it to the database meta
	// directory, which is writable even in the hardened image.
	SpillDir string

	// CompactionVerifyErrorCounter is incremented when post-compaction
	// verification fails. Optional; if nil, no metric is recorded.
	CompactionVerifyErrorCounter prometheus.Counter

	// LocalFileOpener optionally opens a local LTX file for compaction.
	// If nil or returns os.ErrNotExist, falls back to remote.
	// This is used by DB to prefer local files over remote for consistency.
	LocalFileOpener func(level int, minTXID, maxTXID ltx.TXID) (io.ReadCloser, error)

	// LocalFileDeleter optionally deletes local LTX files after retention.
	// If nil, only remote files are deleted.
	LocalFileDeleter func(level int, minTXID, maxTXID ltx.TXID) error

	// CacheGetter optionally retrieves cached MaxLTXFileInfo for a level.
	// If nil, max file info is always fetched from remote.
	CacheGetter func(level int) (*ltx.FileInfo, bool)

	// CacheSetter optionally stores MaxLTXFileInfo for a level.
	// If nil, max file info is not cached.
	CacheSetter func(level int, info *ltx.FileInfo)

	// SourceGapHandler is invoked when a TXID gap is detected in the source
	// level during compaction. Used to trigger recovery, such as re-uploading
	// missing L0 files from disk.
	SourceGapHandler func(srcLevel int, expectedMinTXID, actualMinTXID ltx.TXID)
}

type snapshotTransitionLog struct {
	mu        sync.Mutex
	baselines map[int]ltx.TXID
}

func (l *snapshotTransitionLog) warn(ctx context.Context, logger *slog.Logger, srcLevel, dstLevel int, expected, actual, snapshot, retiredMin ltx.TXID) {
	l.mu.Lock()
	if l.baselines[srcLevel] >= snapshot {
		l.mu.Unlock()
		return
	}
	if l.baselines == nil {
		l.baselines = make(map[int]ltx.TXID)
	}
	l.baselines[srcLevel] = snapshot
	l.mu.Unlock()
	logger.WarnContext(ctx, "snapshot baseline adopted; historical continuity abandoned",
		"src_level", srcLevel, "dst_level", dstLevel,
		"expected_txid", expected.String(), "actual_txid", actual.String(),
		"snapshot_max_txid", snapshot.String(),
		"retired_min_txid", retiredMin.String(), "retired_max_txid", snapshot.String(),
		"reason", "local healing unavailable")
}

// NewCompactor creates a new Compactor with the given client and logger.
func NewCompactor(client ReplicaClient, logger *slog.Logger) *Compactor {
	if logger == nil {
		logger = slog.Default()
	}
	return &Compactor{
		client:           client,
		logger:           logger,
		MaxSourceFiles:   DefaultCompactionMaxSourceFiles,
		RetentionEnabled: true,
	}
}

func (c *Compactor) setLogger(logger *slog.Logger) {
	c.logger = logger
}

// MaxLTXFileInfo returns metadata for the last LTX file in a level.
// Uses cache if available, otherwise fetches from remote.
func (c *Compactor) MaxLTXFileInfo(ctx context.Context, level int) (ltx.FileInfo, error) {
	if c.CacheGetter != nil && level != SnapshotLevel {
		if info, ok := c.CacheGetter(level); ok {
			return *info, nil
		}
	}

	itr, err := c.client.LTXFiles(ctx, level, 0, false)
	if err != nil {
		return ltx.FileInfo{}, err
	}
	defer itr.Close()

	var info ltx.FileInfo
	for itr.Next() {
		item := itr.Item()
		if item.MaxTXID > info.MaxTXID {
			info = *item
		}
	}

	if c.CacheSetter != nil && info.MaxTXID > 0 {
		c.CacheSetter(level, &info)
	}

	return info, itr.Close()
}

// Compact compacts source level files into the destination level and returns the last file written.
// Returns ErrNoCompaction if there are no files to compact.
func (c *Compactor) Compact(ctx context.Context, dstLevel int) (*ltx.FileInfo, error) {
	prevMaxInfo, err := c.MaxLTXFileInfo(ctx, dstLevel)
	if err != nil {
		return nil, fmt.Errorf("cannot determine max ltx file for destination level: %w", err)
	}
	info, more, err := c.compactBatch(ctx, dstLevel, prevMaxInfo.MaxTXID)
	if err != nil || !more {
		return info, err
	}

	// Drain only the sources that exist now, so a source level that keeps
	// receiving files cannot hold this call open indefinitely.
	srcMaxInfo, err := c.MaxLTXFileInfo(ctx, dstLevel-1)
	if err != nil {
		return info, fmt.Errorf("cannot determine max ltx file for source level: %w", err)
	}
	for more && info.MaxTXID < srcMaxInfo.MaxTXID {
		if err := ctx.Err(); err != nil {
			return info, err
		}
		last := info
		info, more, err = c.compactBatch(ctx, dstLevel, last.MaxTXID)
		if errors.Is(err, ErrNoCompaction) {
			return last, nil
		} else if err != nil {
			if info == nil {
				info = last
			}
			return info, err
		}
	}
	return info, nil
}

// compactBatch writes one destination file and reports whether the source cap left more to compact.
func (c *Compactor) compactBatch(ctx context.Context, dstLevel int, prevMaxTXID ltx.TXID) (info *ltx.FileInfo, more bool, err error) {
	srcLevel := dstLevel - 1
	seekTXID := prevMaxTXID + 1
	producerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	itr, err := c.client.LTXFiles(ctx, srcLevel, seekTXID, false)
	if err != nil {
		return nil, false, fmt.Errorf("source ltx files after %s: %w", seekTXID, err)
	}
	defer itr.Close()

	var rdrs []io.Reader
	var done chan struct{}
	defer func() {
		cancel()
		for _, rd := range rdrs {
			if closer, ok := rd.(io.Closer); ok {
				if closeErr := closer.Close(); closeErr != nil {
					err = errors.Join(err, fmt.Errorf("close compaction input: %w", closeErr))
				}
			}
		}
		if done != nil {
			<-done
		}
	}()

	var minTXID, maxTXID, baselineTXID ltx.TXID
	for itr.Next() {
		info := itr.Item()
		if info.MaxTXID <= baselineTXID {
			continue
		}

		// Split only where the next source continues the batch exactly. An
		// overlapping source joins the batch so the next pass cannot leave a
		// hole, and a gap keeps its existing stop below.
		if c.MaxSourceFiles > 0 && len(rdrs) >= c.MaxSourceFiles && info.MinTXID == maxTXID+1 {
			more = true
			c.logger.Info("compaction source file limit reached",
				"ltx_level", dstLevel,
				"min_txid", minTXID,
				"max_txid", maxTXID,
				"max_source_files", c.MaxSourceFiles)
			break
		}

		// When L1 already has files, L0 must continue exactly at seekTXID or L1
		// would become non-contiguous: L0 retention only deletes files already
		// compacted into L1, so a missing seek file is always a real gap. Above
		// L0 the initial seek check does not apply — snapshot retention
		// legitimately deletes source files past a lagging destination level.
		var expectedMinTXID ltx.TXID
		if len(rdrs) > 0 {
			expectedMinTXID = maxTXID + 1
		} else if baselineTXID != 0 {
			expectedMinTXID = baselineTXID + 1
		} else if srcLevel == 0 && prevMaxTXID > 0 {
			expectedMinTXID = seekTXID
		}
		straddlesBaseline := baselineTXID != 0 && len(rdrs) == 0 && info.MinTXID <= baselineTXID+1
		if expectedMinTXID != 0 && info.MinTXID != expectedMinTXID && !straddlesBaseline {
			if info.MinTXID < expectedMinTXID {
				if srcLevel == 0 || baselineTXID != 0 {
					return nil, false, fmt.Errorf("overlapping transaction ids in source files at level %d: expected min %s, got %s", srcLevel, expectedMinTXID, info.MinTXID)
				}
			} else if len(rdrs) > 0 {
				if srcLevel == 0 {
					c.logger.Warn("stopping compaction at TXID gap",
						"ltx_level", srcLevel,
						"expected_min_txid", expectedMinTXID,
						"actual_min_txid", info.MinTXID)
					if c.SourceGapHandler != nil {
						c.SourceGapHandler(srcLevel, expectedMinTXID, info.MinTXID)
					}
				} else {
					// Above L0, compact the contiguous prefix so the next run can start after the gap.
					c.logger.Warn("compacting contiguous inputs before TXID gap",
						"ltx_level", srcLevel,
						"prev_max_txid", maxTXID,
						"next_min_txid", info.MinTXID)
				}
				break
			}
			localUnavailable := true
			if srcLevel == 0 && c.LocalFileOpener != nil {
				f, err := c.LocalFileOpener(0, expectedMinTXID, expectedMinTXID)
				switch {
				case err == nil:
					if err := f.Close(); err != nil {
						return nil, false, fmt.Errorf("close local gap probe: %w", err)
					}
					localUnavailable = false
				case !errors.Is(err, fs.ErrNotExist):
					return nil, false, fmt.Errorf("probe local gap file: %w", err)
				}
			}
			var snapshot ltx.FileInfo
			if localUnavailable {
				snapshot, err = c.MaxLTXFileInfo(ctx, SnapshotLevel)
				if err != nil {
					return nil, false, fmt.Errorf("snapshot baseline: %w", err)
				}
			}
			if snapshot.MaxTXID >= info.MinTXID-1 {
				baselineTXID = snapshot.MaxTXID
				c.snapshotTransitions.warn(ctx, c.logger, srcLevel, dstLevel, expectedMinTXID, info.MinTXID, snapshot.MaxTXID, expectedMinTXID)
				if info.MaxTXID <= baselineTXID {
					continue
				}
			} else if srcLevel == 0 {
				c.logger.Warn("stopping compaction at TXID gap",
					"ltx_level", srcLevel,
					"expected_min_txid", expectedMinTXID,
					"actual_min_txid", info.MinTXID)
				if c.SourceGapHandler != nil {
					c.SourceGapHandler(srcLevel, expectedMinTXID, info.MinTXID)
				}
				break
			}
		}

		if minTXID == 0 || info.MinTXID < minTXID {
			minTXID = info.MinTXID
		}
		maxTXID = max(maxTXID, info.MaxTXID)

		if c.LocalFileOpener != nil {
			if f, err := c.LocalFileOpener(srcLevel, info.MinTXID, info.MaxTXID); err == nil {
				rdrs = append(rdrs, f)
				continue
			} else if !os.IsNotExist(err) {
				return nil, false, fmt.Errorf("open local ltx file: %w", err)
			}
		}

		f, err := c.client.OpenLTXFile(producerCtx, info.Level, info.MinTXID, info.MaxTXID, 0, 0)
		if err != nil {
			return nil, false, fmt.Errorf("open ltx file: %w", err)
		}
		rdrs = append(rdrs, internal.NewResumableReader(producerCtx, c.client, info.Level, info.MinTXID, info.MaxTXID, info.Size, f, c.logger))
	}
	if err := itr.Close(); err != nil {
		return nil, false, fmt.Errorf("close source iterator: %w", err)
	}
	if len(rdrs) == 0 {
		return nil, false, ErrNoCompaction
	}

	pr, pw := io.Pipe()
	done = make(chan struct{})
	go func() {
		defer close(done)
		_ = pw.CloseWithError(compactLTX(producerCtx, pw, rdrs, c.SpillDir))
	}()

	info, err = c.client.WriteLTXFile(ctx, dstLevel, minTXID, maxTXID, pr)
	_ = pr.CloseWithError(err)
	if err != nil {
		if dstLevel != SnapshotLevel && IsLTXExistsError(err) {
			existingInfo, verifyErr := c.verifyExistingCompactedFile(ctx, dstLevel, minTXID, maxTXID)
			if verifyErr != nil {
				return nil, false, fmt.Errorf("write ltx file: %w (%v)", err, verifyErr)
			}
			info = existingInfo
		} else {
			return nil, false, fmt.Errorf("write ltx file: %w", err)
		}
	}

	if c.CacheSetter != nil {
		c.CacheSetter(dstLevel, info)
	}

	// Verify level consistency if enabled
	if c.VerifyCompaction {
		if err := c.VerifyLevelConsistency(ctx, dstLevel); err != nil {
			c.logger.Warn("post-compaction verification failed",
				"ltx_level", dstLevel,
				"error", err)
			if c.CompactionVerifyErrorCounter != nil {
				c.CompactionVerifyErrorCounter.Inc()
			}
		}
	}

	return info, more, nil
}

func (c *Compactor) verifyExistingCompactedFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID) (*ltx.FileInfo, error) {
	itr, err := c.client.LTXFiles(ctx, level, minTXID, false)
	if err != nil {
		return nil, fmt.Errorf("list existing ltx files: %w", err)
	}
	var existingInfo *ltx.FileInfo
	for itr.Next() {
		item := itr.Item()
		if item.Level == level && item.MinTXID == minTXID && item.MaxTXID == maxTXID {
			infoCopy := *item
			existingInfo = &infoCopy
			break
		}
	}
	if err := errors.Join(itr.Err(), itr.Close()); err != nil {
		return nil, fmt.Errorf("close existing ltx iterator: %w", err)
	}
	if existingInfo == nil {
		return nil, fmt.Errorf("existing ltx file not found in remote listing for level=%d minTXID=%s maxTXID=%s", level, minTXID, maxTXID)
	}

	rc, err := c.client.OpenLTXFile(ctx, level, minTXID, maxTXID, 0, 0)
	if err != nil {
		return nil, fmt.Errorf("open existing ltx file: %w", err)
	}
	defer func() { _ = rc.Close() }()

	dec := ltx.NewDecoder(rc)
	dec.SetRetainPageIndex(false)
	if err := dec.Verify(); err != nil {
		return nil, fmt.Errorf("verify existing ltx file: %w", err)
	}
	hdr := dec.Header()
	if hdr.MinTXID != minTXID || hdr.MaxTXID != maxTXID || hdr.PageSize == 0 {
		return nil, fmt.Errorf("existing ltx file header mismatch: got %s-%s (pageSize=%d), want %s-%s", hdr.MinTXID, hdr.MaxTXID, hdr.PageSize, minTXID, maxTXID)
	}

	c.logger.Debug("compacted ltx file already exists remotely and verified, treating as already compacted",
		"ltx_level", level,
		"minTXID", minTXID,
		"maxTXID", maxTXID,
		"size", existingInfo.Size)

	return existingInfo, nil
}

func compactLTX(ctx context.Context, w io.Writer, sources []io.Reader, spillDir string) error {
	readers := make([]io.Reader, len(sources))
	var flags uint32
	var checksumEndpoints []int
	for i, source := range sources {
		hdr, replay, err := ltx.PeekHeader(source)
		if err != nil {
			return fmt.Errorf("peek input %d header: %w", i, err)
		}
		readers[i] = replay
		if hdr.NoChecksum() {
			flags = ltx.HeaderFlagNoChecksum
		}
		if !hdr.NoChecksum() && ((i == 0 && hdr.PreApplyChecksum != 0) || i == len(sources)-1) {
			checksumEndpoints = append(checksumEndpoints, i)
		}
	}
	if flags == ltx.HeaderFlagNoChecksum {
		var wg sync.WaitGroup
		defer wg.Wait()
		for _, i := range checksumEndpoints {
			r := readers[i]
			pr, pw := io.Pipe()
			defer func() { _ = pr.Close() }()
			wg.Go(func() { _ = pw.CloseWithError(copyLTXWithoutChecksums(pw, r, spillDir)) })
			readers[i] = pr
		}
	}
	comp, err := ltx.NewCompactor(w, readers)
	if err != nil {
		return fmt.Errorf("new ltx compactor: %w", err)
	}
	comp.HeaderFlags = flags
	comp.SetSpillDir(spillDir)
	return comp.Compact(ctx)
}

func copyLTXWithoutChecksums(w io.Writer, r io.Reader, spillDir string) (err error) {
	dec := ltx.NewDecoder(r)
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return err
	}
	hdr := dec.Header()
	hdr.Flags |= ltx.HeaderFlagNoChecksum
	hdr.PreApplyChecksum = 0

	enc, err := ltx.NewEncoder(w)
	if err != nil {
		return err
	}
	enc.SetSpillDir(spillDir)
	defer func() {
		if cerr := enc.Cleanup(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	if err := enc.EncodeHeader(hdr); err != nil {
		return err
	}
	page := make([]byte, hdr.PageSize)
	var ph ltx.PageHeader
	for {
		if err := dec.DecodePage(&ph, page); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if err := enc.EncodePage(ph, page); err != nil {
			return err
		}
	}
	if err := dec.Close(); err != nil {
		return err
	}
	trailer := dec.Trailer()
	if err := trailer.Validate(dec.Header()); err != nil {
		return err
	}
	return enc.Close()
}

// VerifyLevelConsistency checks that LTX files at the given level have
// contiguous TXID ranges (prevMaxTXID + 1 == currMinTXID for consecutive files).
// Returns an error describing any gaps or overlaps found.
func (c *Compactor) VerifyLevelConsistency(ctx context.Context, level int) error {
	itr, err := c.client.LTXFiles(ctx, level, 0, false)
	if err != nil {
		return fmt.Errorf("fetch ltx files: %w", err)
	}
	defer itr.Close()

	var prevInfo *ltx.FileInfo
	var snapshot ltx.FileInfo
	var snapshotLoaded bool
	for itr.Next() {
		info := itr.Item()

		// Skip first file - nothing to compare against
		if prevInfo == nil {
			prevInfo = info
			continue
		}

		// Check for TXID contiguity: prev.MaxTXID + 1 should equal curr.MinTXID
		expectedMinTXID := prevInfo.MaxTXID + 1
		if info.MinTXID != expectedMinTXID {
			if info.MinTXID > expectedMinTXID {
				if !snapshotLoaded {
					snapshot, err = c.MaxLTXFileInfo(ctx, SnapshotLevel)
					if err != nil {
						return fmt.Errorf("snapshot baseline: %w", err)
					}
					snapshotLoaded = true
				}
				if snapshot.MaxTXID >= info.MinTXID-1 {
					prevInfo = info
					continue
				}
				return fmt.Errorf("TXID gap detected: prev.MaxTXID=%s, next.MinTXID=%s (expected %s)",
					prevInfo.MaxTXID, info.MinTXID, expectedMinTXID)
			}
			return fmt.Errorf("TXID overlap detected: prev.MaxTXID=%s, next.MinTXID=%s",
				prevInfo.MaxTXID, info.MinTXID)
		}

		prevInfo = info
	}

	if err := itr.Close(); err != nil {
		return fmt.Errorf("close iterator: %w", err)
	}

	return nil
}

// EnforceSnapshotRetention enforces retention of snapshot level files by timestamp.
// Files older than the retention duration are deleted (except the newest is always kept).
// Returns the minimum snapshot TXID still retained (useful for cascading retention to lower levels).
func (c *Compactor) EnforceSnapshotRetention(ctx context.Context, retention time.Duration) (ltx.TXID, error) {
	timestamp := time.Now().Add(-retention)
	c.logger.Debug("enforcing snapshot retention", "timestamp", timestamp)

	itr, err := c.client.LTXFiles(ctx, SnapshotLevel, 0, false)
	if err != nil {
		return 0, fmt.Errorf("fetch ltx files: %w", err)
	}
	defer itr.Close()

	var deleted []*ltx.FileInfo
	var lastInfo *ltx.FileInfo
	var minSnapshotTXID ltx.TXID

	for itr.Next() {
		info := itr.Item()
		lastInfo = info

		if info.CreatedAt.Before(timestamp) {
			deleted = append(deleted, info)
			continue
		}

		if minSnapshotTXID == 0 || info.MaxTXID < minSnapshotTXID {
			minSnapshotTXID = info.MaxTXID
		}
	}

	if len(deleted) > 0 && deleted[len(deleted)-1] == lastInfo {
		deleted = deleted[:len(deleted)-1]
	}

	if !c.RetentionEnabled {
		c.logger.Debug("skipping remote deletion (retention disabled)", "ltx_level", SnapshotLevel, "count", len(deleted))
	} else if err := c.client.DeleteLTXFiles(ctx, deleted); err != nil {
		return 0, fmt.Errorf("remove ltx files: %w", err)
	}

	if c.LocalFileDeleter != nil {
		for _, info := range deleted {
			c.logger.Debug("deleting local ltx file",
				"ltx_level", SnapshotLevel,
				"minTXID", info.MinTXID,
				"maxTXID", info.MaxTXID)
			if err := c.LocalFileDeleter(SnapshotLevel, info.MinTXID, info.MaxTXID); err != nil {
				c.logger.Error("failed to remove local ltx file", "error", err)
			}
		}
	}

	return minSnapshotTXID, nil
}

// EnforceRetentionByTXID deletes files at the given level with maxTXID below the target.
// Always keeps at least one file.
func (c *Compactor) EnforceRetentionByTXID(ctx context.Context, level int, txID ltx.TXID) error {
	c.logger.Debug("enforcing retention", "ltx_level", level, "txid", txID)

	itr, err := c.client.LTXFiles(ctx, level, 0, false)
	if err != nil {
		return fmt.Errorf("fetch ltx files: %w", err)
	}
	defer itr.Close()

	var deleted []*ltx.FileInfo
	var lastInfo *ltx.FileInfo
	for itr.Next() {
		info := itr.Item()
		lastInfo = info

		if info.MaxTXID < txID {
			deleted = append(deleted, info)
			continue
		}
	}

	if len(deleted) > 0 && deleted[len(deleted)-1] == lastInfo {
		deleted = deleted[:len(deleted)-1]
	}

	if !c.RetentionEnabled {
		c.logger.Debug("skipping remote deletion (retention disabled)", "ltx_level", level, "count", len(deleted))
	} else if err := c.client.DeleteLTXFiles(ctx, deleted); err != nil {
		return fmt.Errorf("remove ltx files: %w", err)
	}

	if c.LocalFileDeleter != nil {
		for _, info := range deleted {
			c.logger.Debug("deleting local ltx file",
				"ltx_level", level,
				"minTXID", info.MinTXID,
				"maxTXID", info.MaxTXID)
			if err := c.LocalFileDeleter(level, info.MinTXID, info.MaxTXID); err != nil {
				c.logger.Error("failed to remove local ltx file", "error", err)
			}
		}
	}

	return nil
}

// EnforceL0Retention retains L0 files based on L1 compaction progress and time.
// Files are only deleted if they have been compacted into L1 AND are older than retention.
// This ensures contiguous L0 coverage for VFS reads.
func (c *Compactor) EnforceL0Retention(ctx context.Context, retention time.Duration) error {
	if retention <= 0 {
		return nil
	}

	c.logger.Debug("enforcing l0 retention", "retention", retention)

	itr, err := c.client.LTXFiles(ctx, 1, 0, false)
	if err != nil {
		return fmt.Errorf("fetch l1 files: %w", err)
	}
	var maxL1TXID ltx.TXID
	for itr.Next() {
		info := itr.Item()
		if info.MaxTXID > maxL1TXID {
			maxL1TXID = info.MaxTXID
		}
	}
	if err := itr.Close(); err != nil {
		return fmt.Errorf("close l1 iterator: %w", err)
	}
	if maxL1TXID == 0 {
		return nil
	}

	threshold := time.Now().Add(-retention)
	itr, err = c.client.LTXFiles(ctx, 0, 0, false)
	if err != nil {
		return fmt.Errorf("fetch l0 files: %w", err)
	}
	defer itr.Close()

	var (
		deleted      []*ltx.FileInfo
		lastInfo     *ltx.FileInfo
		processedAll = true
	)
	for itr.Next() {
		info := itr.Item()
		lastInfo = info

		createdAt := info.CreatedAt
		if createdAt.IsZero() {
			createdAt = threshold
		}

		if createdAt.After(threshold) {
			processedAll = false
			break
		}

		if info.MaxTXID <= maxL1TXID {
			deleted = append(deleted, info)
		}
	}

	if processedAll && len(deleted) > 0 && lastInfo != nil && deleted[len(deleted)-1] == lastInfo {
		deleted = deleted[:len(deleted)-1]
	}

	if len(deleted) == 0 {
		return nil
	}

	if !c.RetentionEnabled {
		c.logger.Debug("skipping remote deletion (retention disabled)", "ltx_level", 0, "count", len(deleted))
	} else if err := c.client.DeleteLTXFiles(ctx, deleted); err != nil {
		return fmt.Errorf("remove expired l0 files: %w", err)
	}

	if c.LocalFileDeleter != nil {
		for _, info := range deleted {
			c.logger.Debug("deleting expired local l0 file",
				"minTXID", info.MinTXID,
				"maxTXID", info.MaxTXID)
			if err := c.LocalFileDeleter(0, info.MinTXID, info.MaxTXID); err != nil {
				c.logger.Error("failed to remove local l0 file", "error", err)
			}
		}
	}

	c.logger.Info("l0 retention enforced", "deleted_count", len(deleted), "max_l1_txid", maxL1TXID)

	return nil
}
