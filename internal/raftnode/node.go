// Package raftnode owns the Raft lifecycle for one cluster member: the TCP
// transport, BoltDB log/stable stores, the file snapshot store, cluster
// bootstrap, membership changes, and command proposal.
package raftnode

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/pranith27/distributed-kv-store/internal/store"
)

// Config describes one node. Zero values for the timing/snapshot fields fall
// back to the production defaults in Start.
type Config struct {
	// ID uniquely identifies the node in the Raft configuration.
	ID string
	// RaftBind is the address the Raft TCP transport listens on.
	RaftBind string
	// RaftAddr is the address peers use to reach this node's Raft transport.
	// Defaults to RaftBind.
	RaftAddr string
	// HTTPAddr / GRPCAddr are the advertised client API addresses recorded
	// in the peer directory (used for request forwarding).
	HTTPAddr string
	GRPCAddr string
	// DataDir holds raft.db (log + stable store), fsm.db (state), and the
	// snapshots directory.
	DataDir string
	// Bootstrap starts a brand-new single-node cluster. Ignored when the
	// data directory already contains Raft state.
	Bootstrap bool

	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	LeaderLeaseTimeout time.Duration
	CommitTimeout      time.Duration

	// SnapshotThreshold is the number of log entries that triggers a
	// snapshot (and therefore log compaction).
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	TrailingLogs      uint64

	// SweepInterval controls the FSM TTL sweeper; <= 0 uses the default.
	SweepInterval time.Duration

	// LogOutput receives Raft's logs; nil means stderr.
	LogOutput io.Writer
}

func (c *Config) applyDefaults() {
	if c.RaftAddr == "" {
		c.RaftAddr = c.RaftBind
	}
	if c.HeartbeatTimeout == 0 {
		c.HeartbeatTimeout = 1 * time.Second
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = 1 * time.Second
	}
	if c.LeaderLeaseTimeout == 0 {
		c.LeaderLeaseTimeout = 500 * time.Millisecond
	}
	if c.CommitTimeout == 0 {
		c.CommitTimeout = 50 * time.Millisecond
	}
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = 1024
	}
	if c.SnapshotInterval == 0 {
		c.SnapshotInterval = 30 * time.Second
	}
	if c.TrailingLogs == 0 {
		c.TrailingLogs = 256
	}
	if c.SweepInterval == 0 {
		c.SweepInterval = 1 * time.Second
	}
}

// Node is a running Raft member.
type Node struct {
	cfg Config

	raft      *raft.Raft
	fsm       *store.FSM
	transport *raft.NetworkTransport
	boltStore *raftboltdb.BoltStore

	stopWatcher chan struct{}
	watcherDone chan struct{}

	shutdownOnce sync.Once
	shutdownErr  error
}

// Start brings up the node's Raft instance. The HTTP/gRPC servers are wired
// separately (see internal/app); Start only handles consensus and state.
func Start(cfg Config) (*Node, error) {
	cfg.applyDefaults()
	if cfg.ID == "" {
		return nil, fmt.Errorf("raftnode: ID is required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	logOutput := cfg.LogOutput
	if logOutput == nil {
		logOutput = os.Stderr
	}
	logger := hclog.New(&hclog.LoggerOptions{
		Name:   "raft-" + cfg.ID,
		Output: logOutput,
		Level:  hclog.Info,
	})

	// FSM state (key/value data + peer directory) in its own BoltDB file.
	fsmStore, err := store.Open(filepath.Join(cfg.DataDir, "fsm.db"))
	if err != nil {
		return nil, err
	}
	fsm := store.NewFSM(fsmStore, cfg.SweepInterval)

	// Raft log + stable store in a second BoltDB file.
	boltStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		fsm.Close()
		_ = fsmStore.Close()
		return nil, fmt.Errorf("open raft bolt store: %w", err)
	}

	snapshotStore, err := raft.NewFileSnapshotStoreWithLogger(
		filepath.Join(cfg.DataDir, "snapshots"), 2, logger)
	if err != nil {
		fsm.Close()
		_ = fsmStore.Close()
		_ = boltStore.Close()
		return nil, fmt.Errorf("open snapshot store: %w", err)
	}

	advertise, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
	if err != nil {
		fsm.Close()
		_ = fsmStore.Close()
		_ = boltStore.Close()
		return nil, fmt.Errorf("resolve raft advertise addr: %w", err)
	}
	transport, err := raft.NewTCPTransportWithLogger(cfg.RaftBind, advertise, 3, 10*time.Second, logger)
	if err != nil {
		fsm.Close()
		_ = fsmStore.Close()
		_ = boltStore.Close()
		return nil, fmt.Errorf("create raft transport: %w", err)
	}

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.ID)
	raftCfg.HeartbeatTimeout = cfg.HeartbeatTimeout
	raftCfg.ElectionTimeout = cfg.ElectionTimeout
	raftCfg.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	raftCfg.CommitTimeout = cfg.CommitTimeout
	raftCfg.SnapshotThreshold = cfg.SnapshotThreshold
	raftCfg.SnapshotInterval = cfg.SnapshotInterval
	raftCfg.TrailingLogs = cfg.TrailingLogs
	raftCfg.Logger = logger

	r, err := raft.NewRaft(raftCfg, fsm, boltStore, boltStore, snapshotStore, transport)
	if err != nil {
		fsm.Close()
		_ = fsmStore.Close()
		_ = boltStore.Close()
		_ = transport.Close()
		return nil, fmt.Errorf("create raft: %w", err)
	}

	n := &Node{
		cfg:         cfg,
		raft:        r,
		fsm:         fsm,
		transport:   transport,
		boltStore:   boltStore,
		stopWatcher: make(chan struct{}),
		watcherDone: make(chan struct{}),
	}

	if cfg.Bootstrap {
		existing, err := raft.HasExistingState(boltStore, boltStore, snapshotStore)
		if err != nil {
			n.Shutdown()
			return nil, fmt.Errorf("check existing state: %w", err)
		}
		if !existing {
			configuration := raft.Configuration{
				Servers: []raft.Server{
					{ID: raft.ServerID(cfg.ID), Address: raft.ServerAddress(cfg.RaftAddr)},
				},
			}
			if err := r.BootstrapCluster(configuration).Error(); err != nil {
				n.Shutdown()
				return nil, fmt.Errorf("bootstrap cluster: %w", err)
			}
		}
	}

	go n.watchLeadership()
	return n, nil
}

// watchLeadership upserts this node's peer-directory record whenever it
// becomes leader, so followers can always find the leader's client API
// addresses (including after restarts or address changes).
func (n *Node) watchLeadership() {
	defer close(n.watcherDone)
	for {
		select {
		case <-n.stopWatcher:
			return
		case isLeader := <-n.raft.LeaderCh():
			if !isLeader {
				continue
			}
			self := store.Peer{
				ID:       n.cfg.ID,
				RaftAddr: n.cfg.RaftAddr,
				HTTPAddr: n.cfg.HTTPAddr,
				GRPCAddr: n.cfg.GRPCAddr,
			}
			if _, err := n.Propose(store.NewRegisterPeerCommand(self)); err != nil {
				// Lost leadership mid-proposal or shutting down; the next
				// leader will register itself the same way.
				continue
			}
		}
	}
}

// Shutdown stops Raft and releases all resources. It is idempotent.
func (n *Node) Shutdown() error {
	n.shutdownOnce.Do(func() {
		close(n.stopWatcher)
		<-n.watcherDone
		if err := n.raft.Shutdown().Error(); err != nil {
			n.shutdownErr = fmt.Errorf("raft shutdown: %w", err)
			return
		}
		_ = n.transport.Close()
		n.fsm.Close()
		_ = n.fsm.Store().Close()
		n.shutdownErr = n.boltStore.Close()
	})
	return n.shutdownErr
}

// ID returns the node's Raft server ID.
func (n *Node) ID() string { return n.cfg.ID }

// State returns the node's current Raft state.
func (n *Node) State() raft.RaftState { return n.raft.State() }

// IsLeader reports whether this node is the current leader.
func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// Store returns the FSM's underlying store (for reads and peer lookups).
func (n *Node) Store() *store.Store { return n.fsm.Store() }

// Propose replicates a command through the Raft log. It must be called on
// the leader; on a follower it returns raft.ErrNotLeader. The returned
// result is the FSM's ApplyResult once the entry is committed.
func (n *Node) Propose(cmd *store.Command) (*store.ApplyResult, error) {
	raw, err := cmd.Encode()
	if err != nil {
		return nil, err
	}
	future := n.raft.Apply(raw, 10*time.Second)
	if err := future.Error(); err != nil {
		return nil, err
	}
	result, ok := future.Response().(*store.ApplyResult)
	if !ok {
		return nil, fmt.Errorf("unexpected fsm response %T", future.Response())
	}
	if result.Err != nil {
		return nil, result.Err
	}
	return result, nil
}

// VerifyLeader confirms this node is still the leader by exchanging
// heartbeats with a quorum. Reads performed after a successful verification
// are linearizable leader reads.
func (n *Node) VerifyLeader() error {
	return n.raft.VerifyLeader().Error()
}

// Barrier blocks until every log entry committed up to this point has been
// applied to the FSM. Paired with VerifyLeader it makes leader reads
// linearizable even immediately after a restart, when the FSM may still be
// replaying the log.
func (n *Node) Barrier() error {
	return n.raft.Barrier(10 * time.Second).Error()
}

// LeaderID returns the current leader's server ID, or "" if none is known.
func (n *Node) LeaderID() string {
	_, id := n.raft.LeaderWithID()
	return string(id)
}

// LeaderPeer resolves the current leader's peer-directory record.
func (n *Node) LeaderPeer() (store.Peer, bool) {
	id := n.LeaderID()
	if id == "" {
		return store.Peer{}, false
	}
	peer, found, err := n.fsm.Store().GetPeer(id)
	if err != nil || !found {
		return store.Peer{}, false
	}
	return peer, true
}

// Peers returns the peer directory as this node currently sees it.
func (n *Node) Peers() ([]store.Peer, error) {
	return n.fsm.Store().ListPeers()
}

// AddVoter adds a server to the Raft configuration and registers its peer
// record. Leader only.
func (n *Node) AddVoter(peer store.Peer) error {
	future := n.raft.AddVoter(raft.ServerID(peer.ID), raft.ServerAddress(peer.RaftAddr), 0, 10*time.Second)
	if err := future.Error(); err != nil {
		return fmt.Errorf("add voter %s: %w", peer.ID, err)
	}
	if _, err := n.Propose(store.NewRegisterPeerCommand(peer)); err != nil {
		return fmt.Errorf("register peer %s: %w", peer.ID, err)
	}
	return nil
}

// RemoveServer removes a server from the Raft configuration and the peer
// directory. Leader only.
func (n *Node) RemoveServer(id string) error {
	future := n.raft.RemoveServer(raft.ServerID(id), 0, 10*time.Second)
	if err := future.Error(); err != nil {
		return fmt.Errorf("remove server %s: %w", id, err)
	}
	if _, err := n.Propose(store.NewRemovePeerCommand(id)); err != nil {
		return fmt.Errorf("unregister peer %s: %w", id, err)
	}
	return nil
}

// Stats returns Raft's internal statistics (used by tests to observe
// snapshots and log compaction).
func (n *Node) Stats() map[string]string {
	return n.raft.Stats()
}

// WaitForLeader blocks until this node observes a leader or the timeout
// elapses. It returns the leader's ID.
func (n *Node) WaitForLeader(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id := n.LeaderID(); id != "" {
			return id, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return "", fmt.Errorf("no leader observed within %v", timeout)
}
