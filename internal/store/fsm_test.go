package store

import (
	"bytes"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

func newTestFSM(t *testing.T, sweepInterval time.Duration) (*FSM, *Store) {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "fsm.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	f := NewFSM(s, sweepInterval)
	t.Cleanup(func() {
		f.Close()
		_ = s.Close()
	})
	return f, s
}

func apply(t *testing.T, f *FSM, cmd *Command) *ApplyResult {
	t.Helper()
	raw, err := cmd.Encode()
	if err != nil {
		t.Fatalf("encode command: %v", err)
	}
	result, ok := f.Apply(&raft.Log{Data: raw}).(*ApplyResult)
	if !ok {
		t.Fatalf("unexpected apply response type")
	}
	if result.Err != nil {
		t.Fatalf("apply command: %v", result.Err)
	}
	return result
}

func TestFSMSetGetDelete(t *testing.T) {
	f, s := newTestFSM(t, 0)

	apply(t, f, NewSetCommand("greeting", []byte("hello"), 0))
	value, found, err := s.Get("greeting")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !found || string(value) != "hello" {
		t.Fatalf("get greeting = %q, found=%v; want hello, true", value, found)
	}

	// Overwrite.
	apply(t, f, NewSetCommand("greeting", []byte("world"), 0))
	value, found, err = s.Get("greeting")
	if err != nil || !found || string(value) != "world" {
		t.Fatalf("get greeting after overwrite = %q, found=%v, err=%v", value, found, err)
	}

	// Missing key.
	if _, found, err := s.Get("nope"); err != nil || found {
		t.Fatalf("get missing = found=%v, err=%v; want false, nil", found, err)
	}

	// Delete existing, then delete again.
	if result := apply(t, f, NewDeleteCommand("greeting")); !result.Deleted {
		t.Fatalf("delete existing: Deleted=false, want true")
	}
	if _, found, _ := s.Get("greeting"); found {
		t.Fatalf("key still present after delete")
	}
	if result := apply(t, f, NewDeleteCommand("greeting")); result.Deleted {
		t.Fatalf("delete missing: Deleted=true, want false")
	}
}

func TestFSMTTLExpiryOnRead(t *testing.T) {
	f, s := newTestFSM(t, 0) // sweeper disabled: expiry must be enforced on read

	apply(t, f, NewSetCommand("session", []byte("abc"), 150*time.Millisecond))
	if _, found, err := s.Get("session"); err != nil || !found {
		t.Fatalf("get before expiry: found=%v err=%v", found, err)
	}

	time.Sleep(250 * time.Millisecond)
	if _, found, err := s.Get("session"); err != nil || found {
		t.Fatalf("get after expiry: found=%v err=%v; want false, nil", found, err)
	}

	// Deleting an expired key reports Deleted=false.
	if result := apply(t, f, NewDeleteCommand("session")); result.Deleted {
		t.Fatalf("delete expired key: Deleted=true, want false")
	}
}

func TestFSMSweeperRemovesExpiredKeys(t *testing.T) {
	f, s := newTestFSM(t, 20*time.Millisecond)

	apply(t, f, NewSetCommand("short", []byte("x"), 60*time.Millisecond))
	apply(t, f, NewSetCommand("long", []byte("y"), time.Hour))

	// Wait for the sweeper to physically remove the expired key.
	deadline := time.Now().Add(3 * time.Second)
	for {
		raw := rawEntry(t, s, "short")
		if raw == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sweeper did not remove expired key within 3s")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The unexpired key must survive sweeping.
	if _, found, err := s.Get("long"); err != nil || !found {
		t.Fatalf("unexpired key missing after sweep: found=%v err=%v", found, err)
	}
}

// rawEntry reads the stored bytes for key directly, bypassing TTL checks,
// so tests can observe physical removal by the sweeper.
func rawEntry(t *testing.T, s *Store, key string) []byte {
	t.Helper()
	var raw []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		raw = tx.Bucket(kvBucket).Get([]byte(key))
		return nil
	})
	if err != nil {
		t.Fatalf("raw read: %v", err)
	}
	return raw
}

// bufferSink is an in-memory raft.SnapshotSink for tests.
type bufferSink struct {
	bytes.Buffer
	closed bool
}

func (b *bufferSink) ID() string    { return "test-snapshot" }
func (b *bufferSink) Cancel() error { return nil }
func (b *bufferSink) Close() error  { b.closed = true; return nil }

func TestFSMSnapshotRestore(t *testing.T) {
	f, s := newTestFSM(t, 0)

	apply(t, f, NewSetCommand("alpha", []byte("1"), 0))
	apply(t, f, NewSetCommand("beta", []byte("2"), time.Hour))
	apply(t, f, NewSetCommand("gone", []byte("3"), 30*time.Millisecond))
	apply(t, f, NewRegisterPeerCommand(Peer{
		ID: "node1", RaftAddr: "127.0.0.1:7000", HTTPAddr: "127.0.0.1:8080", GRPCAddr: "127.0.0.1:9090",
	}))

	time.Sleep(60 * time.Millisecond) // let "gone" expire before snapshotting

	snap, err := f.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	sink := &bufferSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("persist snapshot: %v", err)
	}
	if !sink.closed {
		t.Fatalf("snapshot sink was not closed")
	}

	// Restore into a fresh FSM/store that has unrelated state, which the
	// restore must wipe.
	f2, s2 := newTestFSM(t, 0)
	apply(t, f2, NewSetCommand("stale", []byte("x"), 0))

	if err := f2.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("restore: %v", err)
	}

	for key, want := range map[string]string{"alpha": "1", "beta": "2"} {
		value, found, err := s2.Get(key)
		if err != nil || !found || string(value) != want {
			t.Fatalf("restored get %s = %q found=%v err=%v; want %q", key, value, found, err, want)
		}
	}
	if _, found, _ := s2.Get("gone"); found {
		t.Fatalf("expired key present after restore")
	}
	if _, found, _ := s2.Get("stale"); found {
		t.Fatalf("stale key survived restore")
	}
	peer, found, err := s2.GetPeer("node1")
	if err != nil || !found || peer.HTTPAddr != "127.0.0.1:8080" {
		t.Fatalf("restored peer = %+v found=%v err=%v", peer, found, err)
	}
	_ = s
}

func TestFSMPeerCommands(t *testing.T) {
	f, s := newTestFSM(t, 0)

	apply(t, f, NewRegisterPeerCommand(Peer{ID: "n1", RaftAddr: "r1", HTTPAddr: "h1", GRPCAddr: "g1"}))
	apply(t, f, NewRegisterPeerCommand(Peer{ID: "n2", RaftAddr: "r2", HTTPAddr: "h2", GRPCAddr: "g2"}))

	peers, err := s.ListPeers()
	if err != nil || len(peers) != 2 {
		t.Fatalf("list peers = %v, err=%v; want 2 peers", peers, err)
	}

	// Upsert updates in place.
	apply(t, f, NewRegisterPeerCommand(Peer{ID: "n1", RaftAddr: "r1b", HTTPAddr: "h1b", GRPCAddr: "g1b"}))
	peer, found, err := s.GetPeer("n1")
	if err != nil || !found || peer.RaftAddr != "r1b" {
		t.Fatalf("peer after upsert = %+v found=%v err=%v", peer, found, err)
	}

	apply(t, f, NewRemovePeerCommand("n2"))
	if _, found, _ := s.GetPeer("n2"); found {
		t.Fatalf("peer n2 still present after removal")
	}
}
