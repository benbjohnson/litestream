package litestream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

const (
	DefaultHeartbeatInterval     = 5 * time.Minute
	DefaultHeartbeatTimeout      = 30 * time.Second
	MinHeartbeatInterval         = 1 * time.Minute
	heartbeatProbeConcurrency    = 8
	defaultHeartbeatProbeTimeout = 10 * time.Second
)

type HeartbeatClient struct {
	mu         sync.Mutex
	httpClient *http.Client

	URL      string
	Interval time.Duration

	// ProbeInterval is the remote-contact freshness window evaluated on
	// eligible heartbeat ticks. When zero (default), idle replica probing is
	// disabled. The CLI requires 0 or >= MinHeartbeatInterval; library callers
	// may assign any non-negative duration directly.
	ProbeInterval time.Duration

	Timeout time.Duration

	lastPingAt time.Time
}

func NewHeartbeatClient(url string, interval time.Duration) *HeartbeatClient {
	if interval < MinHeartbeatInterval {
		interval = MinHeartbeatInterval
	}

	timeout := DefaultHeartbeatTimeout

	return &HeartbeatClient{
		URL:      url,
		Interval: interval,
		Timeout:  timeout,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

func (c *HeartbeatClient) Ping(ctx context.Context) error {
	if c.URL == "" {
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL, nil)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	return nil
}

func (c *HeartbeatClient) ShouldPing() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Since(c.lastPingAt) >= c.Interval
}

func (c *HeartbeatClient) LastPingAt() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastPingAt
}

func (c *HeartbeatClient) RecordPing() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastPingAt = time.Now()
}

type activeProbe struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type heartbeatProbeGroup struct {
	dbs []*DB
}

// startHeartbeatMonitorIfNeeded starts the heartbeat monitor goroutine if:
// - HeartbeatCheckInterval is configured
// - Heartbeat is configured on the Store
// - The monitor is not already running
func (s *Store) startHeartbeatMonitorIfNeeded() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.heartbeatMonitorRunning {
		return
	}
	if s.HeartbeatCheckInterval <= 0 {
		return
	}
	if !s.hasHeartbeatConfigLocked() {
		return
	}

	s.heartbeatMonitorRunning = true
	s.wg.Go(func() {
		s.monitorHeartbeats(s.ctx)
	})
}

// hasHeartbeatConfigLocked returns true if heartbeat is configured on the Store.
// Must be called with s.mu held.
func (s *Store) hasHeartbeatConfigLocked() bool {
	return s.Heartbeat != nil && s.Heartbeat.URL != ""
}

// monitorHeartbeats periodically checks if heartbeat pings should be sent.
// Heartbeat pings are only sent when ALL databases have synced successfully
// within the heartbeat interval.
func (s *Store) monitorHeartbeats(ctx context.Context) {
	s.Logger.Info("starting heartbeat monitor", "interval", s.HeartbeatCheckInterval)

	ticker := time.NewTicker(s.HeartbeatCheckInterval)
	defer ticker.Stop()

LOOP:
	for {
		select {
		case <-ctx.Done():
			break LOOP
		case <-ticker.C:
		}

		s.sendHeartbeatIfNeeded(ctx)
	}
}

// sendHeartbeatIfNeeded sends a heartbeat ping if:
//   - Heartbeat is configured on the Store
//   - Enough time has passed since the last ping attempt
//   - ALL databases have synced successfully within the heartbeat interval
//   - When ProbeInterval > 0, ALL open databases have recent confirmed remote
//     contact (or pass a destination-deduplicated reachability probe when idle)
func (s *Store) sendHeartbeatIfNeeded(ctx context.Context) {
	hb := s.Heartbeat
	if hb == nil || hb.URL == "" {
		return
	}

	if !hb.ShouldPing() {
		return
	}

	now := time.Now()
	healthySince := now.Add(-hb.Interval)
	dbs := s.DBs()
	if !allDatabasesHealthy(dbs, healthySince) {
		return
	}

	if hb.ProbeInterval > 0 {
		probeSince := now.Add(-hb.ProbeInterval)
		retrySince := now.Add(-min(hb.Interval, hb.ProbeInterval))
		freshGroups := freshHeartbeatGroups(dbs, probeSince)

		var groups []*heartbeatProbeGroup
		byKey := make(map[heartbeatGroupKey]*heartbeatProbeGroup)

		for _, db := range dbs {
			if !db.IsOpen() || db.Replica == nil || db.Replica.Client == nil {
				continue
			}
			if hasFreshRemoteContact(db, probeSince) {
				continue
			}

			// Remote contact is stale (or read-derived contact is no longer valid).
			// Only probe/credit when caught up with a nonzero local position so a
			// probe never masks stalled/failed uploads or a reset database.
			if !isIdleReplicaCaughtUp(db) {
				return
			}

			groupKey, hasGroup := replicaHeartbeatGroup(db.Replica.Client)
			if hasGroup {
				if _, ok := freshGroups[groupKey]; ok {
					continue
				}
			}

			// Cache failed probe attempts so skipped pings do not hammer storage
			// on every check tick.
			if lastAttempt := db.Replica.lastProbeAttempt(); lastAttempt.After(retrySince) {
				return
			}

			if hasGroup {
				if g, ok := byKey[groupKey]; ok {
					g.dbs = append(g.dbs, db)
					continue
				}
				g := &heartbeatProbeGroup{dbs: []*DB{db}}
				byKey[groupKey] = g
				groups = append(groups, g)
			} else {
				groups = append(groups, &heartbeatProbeGroup{dbs: []*DB{db}})
			}
		}

		if len(groups) > 0 {
			if !s.probeReplicaGroups(ctx, groups) {
				return
			}
			now = time.Now()
			if !allDatabasesHealthyWithRemoteContact(s.DBs(), now.Add(-hb.Interval), now.Add(-hb.ProbeInterval)) {
				return
			}
		}
	}

	// Record ping attempt time before making the request to ensure we respect
	// the configured interval even if the ping fails. This prevents rapid
	// retries that could overwhelm the endpoint.
	hb.RecordPing()

	if err := hb.Ping(ctx); err != nil {
		s.Logger.Error("heartbeat ping failed", "url", hb.URL, "error", err)
		return
	}

	s.Logger.Debug("heartbeat ping sent", "url", hb.URL)
}

func (s *Store) probeReplicaGroups(ctx context.Context, groups []*heartbeatProbeGroup) bool {
	sem := semaphore.NewWeighted(heartbeatProbeConcurrency)
	var g errgroup.Group
	admittedAll := true

	for _, grp := range groups {
		if err := sem.Acquire(ctx, 1); err != nil {
			admittedAll = false
			break
		}

		s.mu.Lock()
		allRegistered := true
		for _, db := range grp.dbs {
			if _, ok := s.dbSet[db]; !ok || s.activeProbes[db] != nil {
				allRegistered = false
				break
			}
		}
		if !allRegistered {
			s.mu.Unlock()
			sem.Release(1)
			admittedAll = false
			continue
		}
		dbCtx, dbCancel := context.WithTimeout(ctx, defaultHeartbeatProbeTimeout)
		ap := &activeProbe{cancel: dbCancel, done: make(chan struct{})}
		if s.activeProbes == nil {
			s.activeProbes = make(map[*DB]*activeProbe)
		}
		for _, db := range grp.dbs {
			s.activeProbes[db] = ap
		}
		s.mu.Unlock()

		rep := grp.dbs[0]
		g.Go(func() error {
			defer func() {
				dbCancel()
				s.mu.Lock()
				for _, db := range grp.dbs {
					if s.activeProbes[db] == ap {
						delete(s.activeProbes, db)
					}
				}
				s.mu.Unlock()
				close(ap.done)
				sem.Release(1)
			}()

			err := probeReplicaClient(dbCtx, rep.Replica.Client)
			if err == nil && dbCtx.Err() != nil {
				err = dbCtx.Err()
			}
			// If canceled specifically by UnregisterDB (parent ctx still live and not timed out),
			// stop touching the DBs immediately.
			if errors.Is(dbCtx.Err(), context.Canceled) && ctx.Err() == nil {
				return dbCtx.Err()
			}
			if err == nil {
				now := time.Now()
				for _, db := range grp.dbs {
					// Only credit read contact when still caught up; members
					// that started uploading or failed are evaluated by the
					// final health check using their own sync evidence.
					if isIdleReplicaCaughtUp(db) {
						db.Replica.recordProbeAttempt(now, true)
					}
				}
				return nil
			}
			if ctx.Err() == nil {
				now := time.Now()
				for _, db := range grp.dbs {
					db.Replica.recordProbeAttempt(now, false)
				}
			}
			if !isShutdownError(ctx, err) {
				rep.Logger.Error("heartbeat replica probe failed", "path", rep.Path(), "error", err)
			}
			return err
		})
	}

	waitErr := g.Wait()
	return admittedAll && waitErr == nil
}

func dbReplicaCursorState(db *DB) (valid, caughtUp bool) {
	if !db.IsOpen() || db.Replica == nil || db.Replica.Client == nil {
		return false, false
	}
	rpos := db.Replica.Pos()
	dpos, err := db.Pos()
	if err != nil || rpos.IsZero() || dpos.TXID == 0 {
		return false, false
	}
	return true, dpos.TXID <= rpos.TXID
}

func isIdleReplicaCaughtUp(db *DB) bool {
	_, caughtUp := dbReplicaCursorState(db)
	return caughtUp
}

func hasFreshRemoteContact(db *DB, since time.Time) bool {
	syncAt, readAt := db.Replica.remoteContactTimes()
	valid, caughtUp := dbReplicaCursorState(db)
	if syncAt.After(since) && valid {
		return true
	}
	return readAt.After(since) && caughtUp
}

func freshHeartbeatGroups(dbs []*DB, since time.Time) map[heartbeatGroupKey]struct{} {
	var fresh map[heartbeatGroupKey]struct{}
	for _, db := range dbs {
		if !db.IsOpen() || db.Replica == nil || db.Replica.Client == nil {
			continue
		}
		syncAt, _ := db.Replica.remoteContactTimes()
		if !syncAt.After(since) {
			continue
		}
		if valid, _ := dbReplicaCursorState(db); !valid {
			continue
		}
		if key, ok := replicaHeartbeatGroup(db.Replica.Client); ok {
			if fresh == nil {
				fresh = make(map[heartbeatGroupKey]struct{})
			}
			fresh[key] = struct{}{}
		}
	}
	return fresh
}

// allDatabasesHealthy returns true if all open databases have synced successfully
// since the given time. Returns false if there are no open databases.
func allDatabasesHealthy(dbs []*DB, since time.Time) bool {
	if len(dbs) == 0 {
		return false
	}

	enabledCount := 0
	for _, db := range dbs {
		if !db.IsOpen() {
			continue // skip disabled DBs
		}
		enabledCount++
		lastSync := db.LastSuccessfulSyncAt()
		if lastSync.IsZero() || lastSync.Before(since) {
			return false
		}
	}
	return enabledCount > 0
}

func allDatabasesHealthyWithRemoteContact(dbs []*DB, syncSince, probeSince time.Time) bool {
	if len(dbs) == 0 {
		return false
	}
	freshGroups := freshHeartbeatGroups(dbs, probeSince)

	enabledCount := 0
	for _, db := range dbs {
		if !db.IsOpen() {
			continue // skip disabled DBs
		}
		enabledCount++
		lastSync := db.LastSuccessfulSyncAt()
		if lastSync.IsZero() || lastSync.Before(syncSince) {
			return false
		}
		if db.Replica != nil && db.Replica.Client != nil {
			if hasFreshRemoteContact(db, probeSince) {
				continue
			}
			if !isIdleReplicaCaughtUp(db) {
				return false
			}
			key, ok := replicaHeartbeatGroup(db.Replica.Client)
			if !ok {
				return false
			}
			if _, ok := freshGroups[key]; !ok {
				return false
			}
		}
	}
	return enabledCount > 0
}
