package litestream

import (
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/superfly/ltx"
)

// StatusMonitor manages replication status monitoring and event streaming.
type StatusMonitor struct {
	store *Store

	mu          sync.Mutex
	seq         uint64
	subscribers map[*StatusSubscriber]struct{}
}

// NewStatusMonitor creates a new status monitor.
func NewStatusMonitor(store *Store) *StatusMonitor {
	return &StatusMonitor{
		store:       store,
		subscribers: make(map[*StatusSubscriber]struct{}),
	}
}

// Subscribe returns a subscriber for receiving status events.
// The caller must call Unsubscribe when done to avoid resource leaks.
func (m *StatusMonitor) Subscribe() *StatusSubscriber {
	sub := &StatusSubscriber{
		C: make(chan *StatusEvent, 64),
	}
	m.mu.Lock()
	m.subscribers[sub] = struct{}{}
	m.mu.Unlock()
	return sub
}

// Unsubscribe removes a subscriber and closes its channel.
func (m *StatusMonitor) Unsubscribe(sub *StatusSubscriber) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeSubscriber(sub)
}

// closeSubscriber removes and closes a subscriber. Must be called with mu held.
func (m *StatusMonitor) closeSubscriber(sub *StatusSubscriber) {
	if _, ok := m.subscribers[sub]; ok {
		delete(m.subscribers, sub)
		close(sub.C)
	}
}

// GetFullStatus returns a snapshot of all database statuses.
func (m *StatusMonitor) GetFullStatus() []DatabaseStatus {
	statuses, _ := m.getFullStatusWithBounds()
	return statuses
}

// getFullStatusWithBounds returns a snapshot of all database statuses along with
// the per-database sequence boundary already reflected in each snapshot.
func (m *StatusMonitor) getFullStatusWithBounds() ([]DatabaseStatus, map[string]uint64) {
	dbs := m.store.DBs()
	statuses := make([]DatabaseStatus, 0, len(dbs))
	bounds := make(map[string]uint64, len(dbs))
	for _, db := range dbs {
		status, boundarySeq := m.getDatabaseStatus(db)
		statuses = append(statuses, status)
		bounds[status.Path] = boundarySeq
	}
	return statuses, bounds
}

// NotifySync broadcasts a sync event to all subscribers.
// Called by Replica.AfterSync when LTX files are uploaded.
func (m *StatusMonitor) NotifySync(db *DB, pos ltx.Pos) {
	event := &StatusEvent{
		Type:      "sync",
		Timestamp: time.Now(),
		Database: &DatabaseStatus{
			Path:        db.Path(),
			Enabled:     true,
			ReplicaTXID: pos.TXID.String(),
			Status:      "ok",
		},
	}
	m.broadcast(event)
}

// broadcast sends an event to all subscribers.
// Slow subscribers are marked overflowed, closed, and removed to avoid blocking.
func (m *StatusMonitor) broadcast(event *StatusEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.seq++
	event.seq = m.seq

	for sub := range m.subscribers {
		select {
		case sub.C <- event:
		default:
			// Subscriber is slow; mark overflowed, close and remove it.
			sub.overflowed.Store(true)
			m.closeSubscriber(sub)
		}
	}
}

// getDatabaseStatus gathers status information for a single database and returns
// the sequence boundary already reflected in the sampled replica position.
func (m *StatusMonitor) getDatabaseStatus(db *DB) (DatabaseStatus, uint64) {
	status := DatabaseStatus{
		Path:   db.Path(),
		Status: "unknown",
	}

	status.Enabled = db.IsOpen()
	if !status.Enabled {
		m.mu.Lock()
		boundarySeq := m.seq
		m.mu.Unlock()
		status.Status = "disabled"
		return status, boundarySeq
	}

	// Capture the sequence boundary and replica position together under m.mu
	// so queued sync events up to boundarySeq are already reflected in replicaPos,
	// while later events (including after a reset) have seq > boundarySeq.
	m.mu.Lock()
	boundarySeq := m.seq
	var replicaPos ltx.Pos
	if db.Replica != nil {
		replicaPos = db.Replica.Pos()
	}
	m.mu.Unlock()

	// Get local TXID from L0 directory.
	_, maxTXID, err := db.MaxLTX()
	if err == nil && !replicaPos.IsZero() && maxTXID < replicaPos.TXID {
		// Recheck local position if replica appears ahead due to concurrent writes/uploads.
		if _, recheckMax, recheckErr := db.MaxLTX(); recheckErr == nil && recheckMax > maxTXID {
			maxTXID = recheckMax
		}
	}

	if err == nil && maxTXID > 0 {
		status.LocalTXID = maxTXID.String()
		status.Status = "ok"
	} else if err == nil {
		status.Status = "initializing"
	} else {
		status.Status = "error"
	}

	// Get replica info
	if db.Replica != nil {
		if !replicaPos.IsZero() {
			status.ReplicaTXID = replicaPos.TXID.String()
		}
		if db.Replica.Client != nil {
			status.ReplicaType = db.Replica.Client.Type()
		}

		// Calculate sync lag (local - replica).
		if !replicaPos.IsZero() && maxTXID > replicaPos.TXID {
			status.SyncLag = int64(maxTXID - replicaPos.TXID)
		}
	}

	// Get last sync time
	status.LastSyncAt = db.LastSuccessfulSyncAt()

	// Get file sizes
	if fi, err := os.Stat(db.Path()); err == nil {
		status.DBSize = fi.Size()
	}
	if fi, err := os.Stat(db.WALPath()); err == nil {
		status.WALSize = fi.Size()
	}

	return status, boundarySeq
}

// StatusSubscriber represents a client subscribed to status events.
type StatusSubscriber struct {
	// C is the channel for receiving status events.
	C chan *StatusEvent

	overflowed atomic.Bool
}

// Overflowed reports whether this subscriber was closed because its queue overflowed.
func (s *StatusSubscriber) Overflowed() bool {
	return s.overflowed.Load()
}

// StatusEvent represents a single NDJSON event sent to monitoring clients.
type StatusEvent struct {
	Type      string          `json:"type"` // "full", "sync", or "overflow"
	Timestamp time.Time       `json:"timestamp"`
	Database  *DatabaseStatus `json:"database,omitempty"`
	Error     string          `json:"error,omitempty"`

	seq uint64
}

// DatabaseStatus represents the replication status of a single database.
type DatabaseStatus struct {
	Path        string    `json:"path"`
	Enabled     bool      `json:"enabled"`
	LocalTXID   string    `json:"local_txid,omitempty"`
	ReplicaTXID string    `json:"replica_txid,omitempty"`
	LastSyncAt  time.Time `json:"last_sync_at,omitzero"`
	Status      string    `json:"status"` // "ok", "disabled", "error", "initializing"
	SyncLag     int64     `json:"sync_lag,omitempty"`
	ReplicaType string    `json:"replica_type,omitempty"`
	DBSize      int64     `json:"db_size_bytes,omitempty"`
	WALSize     int64     `json:"wal_size_bytes,omitempty"`
}
