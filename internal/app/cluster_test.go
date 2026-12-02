package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pranith27/distributed-kv-store/api/kvpb"
	"github.com/pranith27/distributed-kv-store/internal/app"
	"github.com/pranith27/distributed-kv-store/internal/raftnode"
	"github.com/pranith27/distributed-kv-store/internal/store"
)

// freePort returns a currently-free TCP port on localhost.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func addr(port int) string { return "127.0.0.1:" + strconv.Itoa(port) }

// nodeConfig builds a config with fresh ports. mutate may override timing
// or snapshot settings for a specific test.
func nodeConfig(t *testing.T, id string, bootstrap bool, mutate func(*app.Config)) app.Config {
	t.Helper()
	raftPort, httpPort, grpcPort := freePort(t), freePort(t), freePort(t)
	cfg := app.Config{
		Config: raftnode.Config{
			ID:        id,
			RaftBind:  addr(raftPort),
			RaftAddr:  addr(raftPort),
			HTTPAddr:  addr(httpPort),
			GRPCAddr:  addr(grpcPort),
			DataDir:   t.TempDir(),
			Bootstrap: bootstrap,
			LogOutput: io.Discard,
		},
		HTTPBind: addr(httpPort),
		GRPCBind: addr(grpcPort),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	return cfg
}

func startNode(t *testing.T, cfg app.Config) *app.App {
	t.Helper()
	a, err := app.Start(cfg)
	if err != nil {
		t.Fatalf("start node %s: %v", cfg.ID, err)
	}
	t.Cleanup(func() { _ = a.Shutdown() })
	return a
}

// join asks the seed node (over HTTP, the same path the binary uses) to add
// the given app as a voter.
func join(t *testing.T, seed *app.App, joining *app.App, joiningCfg app.Config) {
	t.Helper()
	peer := store.Peer{
		ID:       joiningCfg.ID,
		RaftAddr: joiningCfg.RaftAddr,
		HTTPAddr: joiningCfg.HTTPAddr,
		GRPCAddr: joiningCfg.GRPCAddr,
	}
	body, _ := json.Marshal(peer)
	url := "http://" + seed.HTTPAddr() + "/join"
	deadline := time.Now().Add(20 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := http.Post(url, "application/json", bytes.NewReader(body))
		if err != nil {
			lastErr = err
		} else {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("join status %d: %s", resp.StatusCode, raw)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("join %s via %s: %v", joiningCfg.ID, seed.Node().ID(), lastErr)
}

// startCluster brings up a 3-node cluster and waits for a leader.
func startCluster(t *testing.T, mutate func(*app.Config)) []*app.App {
	t.Helper()
	cfgs := []app.Config{
		nodeConfig(t, "node1", true, mutate),
		nodeConfig(t, "node2", false, mutate),
		nodeConfig(t, "node3", false, mutate),
	}
	apps := make([]*app.App, 3)
	for i, cfg := range cfgs {
		apps[i] = startNode(t, cfg)
	}
	join(t, apps[0], apps[1], cfgs[1])
	join(t, apps[0], apps[2], cfgs[2])
	waitForLeader(t, apps, 20*time.Second)
	return apps
}

func leaderOf(apps []*app.App) *app.App {
	for _, a := range apps {
		if a.Node().IsLeader() {
			return a
		}
	}
	return nil
}

func waitForLeader(t *testing.T, apps []*app.App, timeout time.Duration) *app.App {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if leader := leaderOf(apps); leader != nil {
			return leader
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("no leader elected within %v", timeout)
	return nil
}

func followerOf(apps []*app.App) *app.App {
	for _, a := range apps {
		if !a.Node().IsLeader() {
			return a
		}
	}
	return nil
}

var httpClient = &http.Client{Timeout: 10 * time.Second}

func httpPut(t *testing.T, base, key, value string, ttlSeconds int64) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"value": value, "ttl_seconds": ttlSeconds})
	req, err := http.NewRequest(http.MethodPut, base+"/kv/"+key, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build put request: %v", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("PUT %s: %v", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("PUT %s: status %d: %s", key, resp.StatusCode, raw)
	}
}

func httpGet(t *testing.T, base, key string) (string, bool) {
	t.Helper()
	resp, err := httpClient.Get(base + "/kv/" + key)
	if err != nil {
		t.Fatalf("GET %s: %v", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return "", false
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s: status %d: %s", key, resp.StatusCode, raw)
	}
	var out struct {
		Value string `json:"value"`
		Found bool   `json:"found"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode GET %s: %v", key, err)
	}
	return out.Value, out.Found
}

func grpcClient(t *testing.T, a *app.App) kvpb.KVStoreClient {
	t.Helper()
	conn, err := grpc.NewClient(a.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc %s: %v", a.GRPCAddr(), err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return kvpb.NewKVStoreClient(conn)
}

// TestThreeNodeFailoverZeroDataLoss is the headline correctness test: write
// keys to a 3-node cluster, kill the leader, and verify a new leader is
// elected in under 5 seconds with every previously written key intact.
func TestThreeNodeFailoverZeroDataLoss(t *testing.T) {
	// Production Raft timings (1s heartbeat/election) so the measured
	// failover reflects the shipped defaults.
	apps := startCluster(t, nil)
	leader := leaderOf(apps)
	follower := followerOf(apps)
	if leader == nil || follower == nil {
		t.Fatalf("cluster did not settle: leader=%v follower=%v", leader, follower)
	}
	t.Logf("initial leader: %s", leader.Node().ID())

	const numKeys = 100
	followerBase := "http://" + follower.HTTPAddr()
	// Write through a follower to exercise request forwarding.
	for i := 0; i < numKeys; i++ {
		httpPut(t, followerBase, fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d", i), 0)
	}
	// A TTL key that must survive failover too.
	httpPut(t, followerBase, "ttl-key", "ttl-value", 3600)

	// Sanity: all keys readable before the failure.
	leaderBase := "http://" + leader.HTTPAddr()
	for i := 0; i < numKeys; i++ {
		got, found := httpGet(t, leaderBase, fmt.Sprintf("key-%03d", i))
		if !found || got != fmt.Sprintf("value-%03d", i) {
			t.Fatalf("pre-failover GET key-%03d = %q found=%v", i, got, found)
		}
	}

	// Kill the leader and measure time to a new leader among the survivors.
	var survivors []*app.App
	for _, a := range apps {
		if a != leader {
			survivors = append(survivors, a)
		}
	}
	start := time.Now()
	if err := leader.Shutdown(); err != nil {
		t.Fatalf("shutdown leader: %v", err)
	}
	newLeader := waitForLeader(t, survivors, 10*time.Second)
	failover := time.Since(start)
	t.Logf("failover: new leader %s elected in %v", newLeader.Node().ID(), failover)
	if failover >= 5*time.Second {
		t.Fatalf("failover took %v, want < 5s", failover)
	}

	// Zero data loss: every key must still be readable from the new leader.
	newBase := "http://" + newLeader.HTTPAddr()
	for i := 0; i < numKeys; i++ {
		got, found := httpGet(t, newBase, fmt.Sprintf("key-%03d", i))
		if !found || got != fmt.Sprintf("value-%03d", i) {
			t.Fatalf("post-failover GET key-%03d = %q found=%v (data loss)", i, got, found)
		}
	}
	if got, found := httpGet(t, newBase, "ttl-key"); !found || got != "ttl-value" {
		t.Fatalf("post-failover GET ttl-key = %q found=%v", got, found)
	}

	// The cluster must accept new writes after failover, via HTTP and gRPC.
	httpPut(t, newBase, "after-failover", "still-working", 0)
	if got, found := httpGet(t, newBase, "after-failover"); !found || got != "still-working" {
		t.Fatalf("post-failover write not readable: %q found=%v", got, found)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	survivorFollower := followerOf(survivors)
	client := grpcClient(t, survivorFollower)
	resp, err := client.Get(ctx, &kvpb.GetRequest{Key: "key-042"})
	if err != nil {
		t.Fatalf("grpc get via follower after failover: %v", err)
	}
	if !resp.GetFound() || string(resp.GetValue()) != "value-042" {
		t.Fatalf("grpc get key-042 = %q found=%v", resp.GetValue(), resp.GetFound())
	}
}

// TestConcurrentWrites hammers the cluster with parallel writers through
// different nodes and verifies every write lands.
func TestConcurrentWrites(t *testing.T) {
	apps := startCluster(t, func(cfg *app.Config) {
		cfg.HeartbeatTimeout = 300 * time.Millisecond
		cfg.ElectionTimeout = 300 * time.Millisecond
		cfg.LeaderLeaseTimeout = 150 * time.Millisecond
		cfg.CommitTimeout = 20 * time.Millisecond
	})

	const writers = 8
	const perWriter = 25
	var wg sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			base := "http://" + apps[w%len(apps)].HTTPAddr()
			for i := 0; i < perWriter; i++ {
				key := fmt.Sprintf("w%d-key-%02d", w, i)
				body, _ := json.Marshal(map[string]any{"value": fmt.Sprintf("v-%d-%d", w, i)})
				req, err := http.NewRequest(http.MethodPut, base+"/kv/"+key, bytes.NewReader(body))
				if err != nil {
					errs <- err
					continue
				}
				resp, err := httpClient.Do(req)
				if err != nil {
					errs <- fmt.Errorf("PUT %s: %w", key, err)
					continue
				}
				raw, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					errs <- fmt.Errorf("PUT %s: status %d: %s", key, resp.StatusCode, raw)
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		t.FailNow()
	}

	leaderBase := "http://" + leaderOf(apps).HTTPAddr()
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			key := fmt.Sprintf("w%d-key-%02d", w, i)
			got, found := httpGet(t, leaderBase, key)
			if !found || got != fmt.Sprintf("v-%d-%d", w, i) {
				t.Fatalf("GET %s = %q found=%v", key, got, found)
			}
		}
	}
	t.Logf("verified %d concurrent writes across %d writers", writers*perWriter, writers)
}

// TestGRPCRoundTrip proves the gRPC API end to end, including TTL.
func TestGRPCRoundTrip(t *testing.T) {
	cfg := nodeConfig(t, "solo", true, nil)
	a := startNode(t, cfg)
	waitForLeader(t, []*app.App{a}, 10*time.Second)
	client := grpcClient(t, a)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	putResp, err := client.Put(ctx, &kvpb.PutRequest{Key: "name", Value: []byte("pranith")})
	if err != nil || !putResp.GetStored() {
		t.Fatalf("grpc put: resp=%v err=%v", putResp, err)
	}
	getResp, err := client.Get(ctx, &kvpb.GetRequest{Key: "name"})
	if err != nil || !getResp.GetFound() || string(getResp.GetValue()) != "pranith" {
		t.Fatalf("grpc get: resp=%v err=%v", getResp, err)
	}

	// TTL over gRPC: 1s expiry, then the key must disappear.
	if _, err := client.Put(ctx, &kvpb.PutRequest{Key: "ephemeral", Value: []byte("x"), TtlSeconds: 1}); err != nil {
		t.Fatalf("grpc put ttl: %v", err)
	}
	if resp, err := client.Get(ctx, &kvpb.GetRequest{Key: "ephemeral"}); err != nil || !resp.GetFound() {
		t.Fatalf("grpc get ephemeral before expiry: resp=%v err=%v", resp, err)
	}
	time.Sleep(1200 * time.Millisecond)
	if resp, err := client.Get(ctx, &kvpb.GetRequest{Key: "ephemeral"}); err != nil || resp.GetFound() {
		t.Fatalf("grpc get ephemeral after expiry: resp=%v err=%v", resp, err)
	}

	delResp, err := client.Delete(ctx, &kvpb.DeleteRequest{Key: "name"})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("grpc delete: resp=%v err=%v", delResp, err)
	}
	if resp, err := client.Get(ctx, &kvpb.GetRequest{Key: "name"}); err != nil || resp.GetFound() {
		t.Fatalf("grpc get after delete: resp=%v err=%v", resp, err)
	}

	status, err := client.ClusterStatus(ctx, &kvpb.ClusterStatusRequest{})
	if err != nil {
		t.Fatalf("grpc status: %v", err)
	}
	if status.GetLeaderId() != "solo" || len(status.GetPeers()) != 1 {
		t.Fatalf("grpc status = %+v; want leader solo with 1 peer", status)
	}
}

// TestSnapshotCompactionAndRestart verifies that crossing the snapshot
// threshold produces a snapshot (log compaction) and that state survives a
// full node restart from disk.
func TestSnapshotCompactionAndRestart(t *testing.T) {
	cfg := nodeConfig(t, "snap", true, func(c *app.Config) {
		c.SnapshotThreshold = 32
		c.SnapshotInterval = 100 * time.Millisecond
		c.TrailingLogs = 16
		c.HeartbeatTimeout = 300 * time.Millisecond
		c.ElectionTimeout = 300 * time.Millisecond
		c.LeaderLeaseTimeout = 150 * time.Millisecond
		c.CommitTimeout = 20 * time.Millisecond
	})
	a := startNode(t, cfg)
	waitForLeader(t, []*app.App{a}, 10*time.Second)
	base := "http://" + a.HTTPAddr()

	const numKeys = 120
	for i := 0; i < numKeys; i++ {
		httpPut(t, base, fmt.Sprintf("snap-%03d", i), fmt.Sprintf("v%d", i), 0)
	}

	// A snapshot must be taken once the log passes the threshold; Raft
	// truncates the covered log entries at that point (compaction).
	deadline := time.Now().Add(15 * time.Second)
	var snapshotIndex int
	for time.Now().Before(deadline) {
		stats := a.Node().Stats()
		snapshotIndex, _ = strconv.Atoi(stats["last_snapshot_index"])
		if snapshotIndex > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if snapshotIndex == 0 {
		t.Fatalf("no snapshot taken within 15s (stats=%v)", a.Node().Stats())
	}
	t.Logf("snapshot taken at log index %d (threshold 32, %d keys written)", snapshotIndex, numKeys)

	// Restart the node from the same data directory; state must be intact.
	if err := a.Shutdown(); err != nil {
		t.Fatalf("shutdown before restart: %v", err)
	}
	restarted, err := app.Start(cfg)
	if err != nil {
		t.Fatalf("restart node: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Shutdown() })
	waitForLeader(t, []*app.App{restarted}, 10*time.Second)

	restartedBase := "http://" + restarted.HTTPAddr()
	for i := 0; i < numKeys; i++ {
		got, found := httpGet(t, restartedBase, fmt.Sprintf("snap-%03d", i))
		if !found || got != fmt.Sprintf("v%d", i) {
			t.Fatalf("after restart GET snap-%03d = %q found=%v", i, got, found)
		}
	}
	t.Logf("all %d keys intact after restart", numKeys)
}
