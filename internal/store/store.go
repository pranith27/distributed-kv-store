// Package store implements the durable state machine for the key-value
// store: a BoltDB-backed key/value table with per-key TTL expiry, plus a
// small peer directory that records how to reach every cluster member.
package store

import (
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	kvBucket   = []byte("kv")
	peerBucket = []byte("peers")
)

// entry is the on-disk representation of a single key.
type entry struct {
	Value []byte `json:"value"`
	// ExpiresAtUnixNano is the absolute expiry time; 0 means the key never
	// expires. The expiry is chosen by the leader when the write is proposed
	// and replicated inside the Raft log entry, so every replica agrees on
	// exactly when the key stops being visible.
	ExpiresAtUnixNano int64 `json:"expires_at,omitempty"`
}

func (e entry) expired(now time.Time) bool {
	return e.ExpiresAtUnixNano != 0 && now.UnixNano() >= e.ExpiresAtUnixNano
}

// Peer describes one cluster member and the addresses at which it can be
// reached. Peers are registered through the Raft log, so the directory is
// consistent on every node and followers can forward requests to the leader.
type Peer struct {
	ID       string `json:"id"`
	RaftAddr string `json:"raft_addr"`
	HTTPAddr string `json:"http_addr"`
	GRPCAddr string `json:"grpc_addr"`
}

// Store wraps a BoltDB database holding the replicated state.
type Store struct {
	db *bolt.DB
}

// Open creates or opens the BoltDB file at path.
func Open(path string) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bolt db: %w", err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(kvBucket); err != nil {
			return err
		}
		_, err := tx.CreateBucketIfNotExists(peerBucket)
		return err
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("create buckets: %w", err)
	}
	return &Store{db: db}, nil
}

// Close releases the database file.
func (s *Store) Close() error {
	return s.db.Close()
}

// Set stores value under key. expiresAt is the absolute expiry time; the
// zero Time means the key never expires.
func (s *Store) Set(key string, value []byte, expiresAt time.Time) error {
	var exp int64
	if !expiresAt.IsZero() {
		exp = expiresAt.UnixNano()
	}
	raw, err := json.Marshal(entry{Value: value, ExpiresAtUnixNano: exp})
	if err != nil {
		return fmt.Errorf("encode entry: %w", err)
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(kvBucket).Put([]byte(key), raw)
	})
}

// Get returns the value for key. found is false when the key is absent or
// its TTL has elapsed.
func (s *Store) Get(key string) (value []byte, found bool, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(kvBucket).Get([]byte(key))
		if raw == nil {
			return nil
		}
		var e entry
		if err := json.Unmarshal(raw, &e); err != nil {
			return fmt.Errorf("decode entry: %w", err)
		}
		if e.expired(time.Now()) {
			return nil
		}
		// Copy: BoltDB byte slices are only valid inside the transaction.
		value = append([]byte(nil), e.Value...)
		found = true
		return nil
	})
	return value, found, err
}

// Delete removes key and reports whether it existed (and was unexpired).
func (s *Store) Delete(key string) (bool, error) {
	existed := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(kvBucket)
		raw := b.Get([]byte(key))
		if raw == nil {
			return nil
		}
		var e entry
		if err := json.Unmarshal(raw, &e); err != nil {
			return fmt.Errorf("decode entry: %w", err)
		}
		existed = !e.expired(time.Now())
		return b.Delete([]byte(key))
	})
	return existed, err
}

// SweepExpired physically removes every expired key and returns how many
// were removed. Sweeping is a local cleanup only: expiry itself is decided
// by the replicated ExpiresAt timestamp, so replicas may sweep at slightly
// different moments without ever disagreeing about a key's visibility.
func (s *Store) SweepExpired(now time.Time) (int, error) {
	removed := 0
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(kvBucket)
		var doomed [][]byte
		err := b.ForEach(func(k, v []byte) error {
			var e entry
			if err := json.Unmarshal(v, &e); err != nil {
				return fmt.Errorf("decode entry: %w", err)
			}
			if e.expired(now) {
				doomed = append(doomed, append([]byte(nil), k...))
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, k := range doomed {
			if err := b.Delete(k); err != nil {
				return err
			}
			removed++
		}
		return nil
	})
	return removed, err
}

// PutPeer inserts or updates a peer-directory record.
func (s *Store) PutPeer(p Peer) error {
	raw, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("encode peer: %w", err)
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(peerBucket).Put([]byte(p.ID), raw)
	})
}

// DeletePeer removes a peer-directory record.
func (s *Store) DeletePeer(id string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(peerBucket).Delete([]byte(id))
	})
}

// GetPeer returns the directory record for id.
func (s *Store) GetPeer(id string) (Peer, bool, error) {
	var p Peer
	found := false
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(peerBucket).Get([]byte(id))
		if raw == nil {
			return nil
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return fmt.Errorf("decode peer: %w", err)
		}
		found = true
		return nil
	})
	return p, found, err
}

// ListPeers returns every peer-directory record.
func (s *Store) ListPeers() ([]Peer, error) {
	var peers []Peer
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(peerBucket).ForEach(func(_, v []byte) error {
			var p Peer
			if err := json.Unmarshal(v, &p); err != nil {
				return fmt.Errorf("decode peer: %w", err)
			}
			peers = append(peers, p)
			return nil
		})
	})
	return peers, err
}

// snapshotData is the serialized form of the whole store, written into a
// Raft snapshot. It deliberately skips keys that are already expired.
type snapshotData struct {
	Entries map[string]entry `json:"entries"`
	Peers   map[string]Peer  `json:"peers"`
}

func (s *Store) snapshot() (*snapshotData, error) {
	data := &snapshotData{
		Entries: make(map[string]entry),
		Peers:   make(map[string]Peer),
	}
	now := time.Now()
	err := s.db.View(func(tx *bolt.Tx) error {
		err := tx.Bucket(kvBucket).ForEach(func(k, v []byte) error {
			var e entry
			if err := json.Unmarshal(v, &e); err != nil {
				return fmt.Errorf("decode entry: %w", err)
			}
			if e.expired(now) {
				return nil
			}
			data.Entries[string(k)] = e
			return nil
		})
		if err != nil {
			return err
		}
		return tx.Bucket(peerBucket).ForEach(func(k, v []byte) error {
			var p Peer
			if err := json.Unmarshal(v, &p); err != nil {
				return fmt.Errorf("decode peer: %w", err)
			}
			data.Peers[string(k)] = p
			return nil
		})
	})
	return data, err
}

func (s *Store) restore(data *snapshotData) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		// Replace both buckets wholesale so no stale keys survive a restore.
		if err := tx.DeleteBucket(kvBucket); err != nil {
			return err
		}
		if err := tx.DeleteBucket(peerBucket); err != nil {
			return err
		}
		kv, err := tx.CreateBucket(kvBucket)
		if err != nil {
			return err
		}
		peers, err := tx.CreateBucket(peerBucket)
		if err != nil {
			return err
		}
		for k, e := range data.Entries {
			raw, err := json.Marshal(e)
			if err != nil {
				return fmt.Errorf("encode entry: %w", err)
			}
			if err := kv.Put([]byte(k), raw); err != nil {
				return err
			}
		}
		for id, p := range data.Peers {
			raw, err := json.Marshal(p)
			if err != nil {
				return fmt.Errorf("encode peer: %w", err)
			}
			if err := peers.Put([]byte(id), raw); err != nil {
				return err
			}
		}
		return nil
	})
}
