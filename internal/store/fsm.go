package store

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// FSM is the Raft finite state machine. It applies committed log entries to
// the BoltDB-backed Store and implements snapshot/restore so Raft can
// compact the log and bring lagging or new replicas up to date quickly.
type FSM struct {
	store *Store

	sweepInterval time.Duration
	stopCh        chan struct{}
	doneCh        chan struct{}
	closeOnce     sync.Once
}

// NewFSM wraps store as a Raft FSM and starts the TTL sweeper goroutine.
// sweepInterval <= 0 disables the sweeper (expiry is still enforced on read).
func NewFSM(store *Store, sweepInterval time.Duration) *FSM {
	f := &FSM{
		store:         store,
		sweepInterval: sweepInterval,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go f.sweepLoop()
	return f
}

// Store exposes the underlying store for reads and peer lookups.
func (f *FSM) Store() *Store { return f.store }

// Close stops the sweeper goroutine. It is idempotent.
func (f *FSM) Close() {
	f.closeOnce.Do(func() {
		close(f.stopCh)
		<-f.doneCh
	})
}

func (f *FSM) sweepLoop() {
	defer close(f.doneCh)
	if f.sweepInterval <= 0 {
		<-f.stopCh
		return
	}
	ticker := time.NewTicker(f.sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-f.stopCh:
			return
		case now := <-ticker.C:
			if _, err := f.store.SweepExpired(now); err != nil {
				log.Printf("store: ttl sweep failed: %v", err)
			}
		}
	}
}

// Apply applies one committed Raft log entry. It returns an *ApplyResult.
func (f *FSM) Apply(l *raft.Log) interface{} {
	cmd, err := DecodeCommand(l.Data)
	if err != nil {
		return &ApplyResult{Err: err}
	}
	switch cmd.Type {
	case CmdSet:
		var expiresAt time.Time
		if cmd.ExpiresAtUnixNano != 0 {
			expiresAt = time.Unix(0, cmd.ExpiresAtUnixNano)
		}
		if err := f.store.Set(cmd.Key, cmd.Value, expiresAt); err != nil {
			return &ApplyResult{Err: err}
		}
		return &ApplyResult{}
	case CmdDelete:
		deleted, err := f.store.Delete(cmd.Key)
		if err != nil {
			return &ApplyResult{Err: err}
		}
		return &ApplyResult{Deleted: deleted}
	case CmdRegisterPeer:
		if cmd.Peer == nil {
			return &ApplyResult{Err: fmt.Errorf("register peer: missing peer")}
		}
		if err := f.store.PutPeer(*cmd.Peer); err != nil {
			return &ApplyResult{Err: err}
		}
		return &ApplyResult{}
	case CmdRemovePeer:
		if err := f.store.DeletePeer(cmd.PeerID); err != nil {
			return &ApplyResult{Err: err}
		}
		return &ApplyResult{}
	default:
		return &ApplyResult{Err: fmt.Errorf("unknown command type %d", cmd.Type)}
	}
}

// fsmSnapshot is an in-memory image of the store at snapshot time.
type fsmSnapshot struct {
	data *snapshotData
}

// Snapshot captures the current state. Raft calls this when the log grows
// past the configured snapshot threshold; the snapshot is persisted and the
// covered log entries are truncated (log compaction).
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	data, err := f.store.snapshot()
	if err != nil {
		return nil, fmt.Errorf("snapshot store: %w", err)
	}
	return &fsmSnapshot{data: data}, nil
}

// Persist writes the snapshot to the sink Raft provides.
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	raw, err := json.Marshal(s.data)
	if err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("encode snapshot: %w", err)
	}
	if _, err := sink.Write(raw); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("write snapshot: %w", err)
	}
	return sink.Close()
}

// Release is a no-op: the snapshot holds no external resources.
func (s *fsmSnapshot) Release() {}

// Restore replaces the store contents with a snapshot received from the
// leader (or loaded from disk on restart).
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var data snapshotData
	if err := json.NewDecoder(rc).Decode(&data); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	if err := f.store.restore(&data); err != nil {
		return fmt.Errorf("restore store: %w", err)
	}
	return nil
}
