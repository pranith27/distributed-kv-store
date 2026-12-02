// Package kvservice is the transport-independent service layer. It enforces
// the consistency rules (writes through Raft, linearizable leader reads) and
// reports ErrNotLeader so the HTTP/gRPC front ends can forward the request
// to the current leader.
package kvservice

import (
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/raft"

	"github.com/pranith27/distributed-kv-store/internal/raftnode"
	"github.com/pranith27/distributed-kv-store/internal/store"
)

// ErrNotLeader is returned when an operation reaches a follower. Leader
// carries the current leader's peer record (zero value if unknown) so the
// caller can forward the request.
type ErrNotLeader struct {
	Leader    store.Peer
	HasLeader bool
}

func (e *ErrNotLeader) Error() string {
	if e.HasLeader {
		return fmt.Sprintf("not leader; current leader is %s", e.Leader.ID)
	}
	return "not leader; no leader is currently known"
}

// Service implements the key-value operations on top of a Raft node.
type Service struct {
	node *raftnode.Node
}

// New returns a Service bound to node.
func New(node *raftnode.Node) *Service {
	return &Service{node: node}
}

// Node exposes the underlying Raft node (used by the app wiring and tests).
func (s *Service) Node() *raftnode.Node { return s.node }

func (s *Service) notLeader() error {
	peer, ok := s.node.LeaderPeer()
	return &ErrNotLeader{Leader: peer, HasLeader: ok}
}

// Put replicates a Set command and returns once it is committed by a quorum.
// ttl <= 0 stores the key without expiry.
func (s *Service) Put(key string, value []byte, ttl time.Duration) error {
	if !s.node.IsLeader() {
		return s.notLeader()
	}
	_, err := s.node.Propose(store.NewSetCommand(key, value, ttl))
	if errors.Is(err, raft.ErrNotLeader) {
		return s.notLeader()
	}
	return err
}

// Get performs a linearizable leader read: leadership is verified against a
// quorum heartbeat, the FSM is caught up to the commit index with a Raft
// barrier, and only then is the value read from local state. Any write
// acknowledged before this read began is therefore visible.
func (s *Service) Get(key string) ([]byte, bool, error) {
	if !s.node.IsLeader() {
		return nil, false, s.notLeader()
	}
	if err := s.node.VerifyLeader(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return nil, false, s.notLeader()
		}
		return nil, false, fmt.Errorf("verify leader: %w", err)
	}
	if err := s.node.Barrier(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return nil, false, s.notLeader()
		}
		return nil, false, fmt.Errorf("raft barrier: %w", err)
	}
	return s.node.Store().Get(key)
}

// Delete replicates a Delete command and reports whether the key existed.
func (s *Service) Delete(key string) (bool, error) {
	if !s.node.IsLeader() {
		return false, s.notLeader()
	}
	result, err := s.node.Propose(store.NewDeleteCommand(key))
	if errors.Is(err, raft.ErrNotLeader) {
		return false, s.notLeader()
	}
	if err != nil {
		return false, err
	}
	return result.Deleted, nil
}

// Join adds a new voter to the cluster. Leader only.
func (s *Service) Join(peer store.Peer) error {
	if !s.node.IsLeader() {
		return s.notLeader()
	}
	return s.node.AddVoter(peer)
}

// Remove drops a server from the cluster. Leader only.
func (s *Service) Remove(id string) error {
	if !s.node.IsLeader() {
		return s.notLeader()
	}
	return s.node.RemoveServer(id)
}

// Status is a point-in-time view of the cluster from this node.
type Status struct {
	State    string
	LeaderID string
	Peers    []store.Peer
}

// ClusterStatus reports this node's Raft state, the leader, and the peer
// directory. It is served locally by every node (no forwarding): it is
// operational metadata, not replicated data.
func (s *Service) ClusterStatus() (Status, error) {
	peers, err := s.node.Peers()
	if err != nil {
		return Status{}, err
	}
	return Status{
		State:    s.node.State().String(),
		LeaderID: s.node.LeaderID(),
		Peers:    peers,
	}, nil
}
