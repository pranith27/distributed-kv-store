package store

import (
	"encoding/json"
	"fmt"
	"time"
)

// CommandType identifies a mutation replicated through the Raft log.
type CommandType int

const (
	CmdSet CommandType = iota
	CmdDelete
	CmdRegisterPeer
	CmdRemovePeer
)

// Command is a single replicated mutation. Commands are JSON-encoded into
// Raft log entries and applied identically by every replica's FSM.
type Command struct {
	Type CommandType `json:"type"`

	// CmdSet / CmdDelete
	Key string `json:"key,omitempty"`

	// CmdSet
	Value []byte `json:"value,omitempty"`
	// ExpiresAtUnixNano is the absolute expiry chosen by the leader at
	// proposal time; 0 means no expiry. Replicating the absolute time (rather
	// than a relative TTL) keeps expiry decisions identical on all replicas.
	ExpiresAtUnixNano int64 `json:"expires_at,omitempty"`

	// CmdRegisterPeer
	Peer *Peer `json:"peer,omitempty"`

	// CmdRemovePeer
	PeerID string `json:"peer_id,omitempty"`
}

// NewSetCommand builds a Set command. ttl <= 0 means the key never expires.
func NewSetCommand(key string, value []byte, ttl time.Duration) *Command {
	cmd := &Command{Type: CmdSet, Key: key, Value: value}
	if ttl > 0 {
		cmd.ExpiresAtUnixNano = time.Now().Add(ttl).UnixNano()
	}
	return cmd
}

// NewDeleteCommand builds a Delete command.
func NewDeleteCommand(key string) *Command {
	return &Command{Type: CmdDelete, Key: key}
}

// NewRegisterPeerCommand builds a peer-directory upsert command.
func NewRegisterPeerCommand(p Peer) *Command {
	return &Command{Type: CmdRegisterPeer, Peer: &p}
}

// NewRemovePeerCommand builds a peer-directory removal command.
func NewRemovePeerCommand(id string) *Command {
	return &Command{Type: CmdRemovePeer, PeerID: id}
}

// Encode serializes the command for the Raft log.
func (c *Command) Encode() ([]byte, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("encode command: %w", err)
	}
	return raw, nil
}

// DecodeCommand parses a command from a Raft log entry.
func DecodeCommand(raw []byte) (*Command, error) {
	var c Command
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("decode command: %w", err)
	}
	return &c, nil
}

// ApplyResult is returned by the FSM for each applied command and surfaced
// to the caller through the Raft ApplyFuture.
type ApplyResult struct {
	// Deleted is set for CmdDelete: whether the key existed.
	Deleted bool
	// Err is set when applying the command failed.
	Err error
}
