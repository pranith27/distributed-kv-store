// Command kvnode runs one member of the distributed key-value store.
//
// Start the first node with -bootstrap, then start additional nodes with
// -join pointing at any existing node's HTTP address:
//
//	kvnode -id node1 -bootstrap -data-dir ./data/node1
//	kvnode -id node2 -join http://127.0.0.1:8080 -data-dir ./data/node2 \
//	       -raft-bind 127.0.0.1:7001 -http-bind 127.0.0.1:8081 -grpc-bind 127.0.0.1:9091
//
// Every flag can also be set through a KV_* environment variable
// (KV_NODE_ID, KV_RAFT_BIND, KV_RAFT_ADDR, KV_HTTP_BIND, KV_HTTP_ADDR,
// KV_GRPC_BIND, KV_GRPC_ADDR, KV_DATA_DIR, KV_BOOTSTRAP, KV_JOIN).
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/pranith27/distributed-kv-store/internal/app"
	"github.com/pranith27/distributed-kv-store/internal/raftnode"
	"github.com/pranith27/distributed-kv-store/internal/store"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return fallback
}

func main() {
	var (
		id        = flag.String("id", envOr("KV_NODE_ID", ""), "unique node ID (required)")
		raftBind  = flag.String("raft-bind", envOr("KV_RAFT_BIND", "127.0.0.1:7000"), "Raft transport listen address")
		raftAddr  = flag.String("raft-addr", envOr("KV_RAFT_ADDR", ""), "Raft address advertised to peers (default: raft-bind)")
		httpBind  = flag.String("http-bind", envOr("KV_HTTP_BIND", "127.0.0.1:8080"), "HTTP API listen address")
		httpAddr  = flag.String("http-addr", envOr("KV_HTTP_ADDR", ""), "HTTP address advertised to peers (default: http-bind)")
		grpcBind  = flag.String("grpc-bind", envOr("KV_GRPC_BIND", "127.0.0.1:9090"), "gRPC API listen address")
		grpcAddr  = flag.String("grpc-addr", envOr("KV_GRPC_ADDR", ""), "gRPC address advertised to peers (default: grpc-bind)")
		dataDir   = flag.String("data-dir", envOr("KV_DATA_DIR", ""), "data directory (default: ./data/<id>)")
		bootstrap = flag.Bool("bootstrap", envBool("KV_BOOTSTRAP", false), "bootstrap a new cluster with this node")
		join      = flag.String("join", envOr("KV_JOIN", ""), "HTTP base URL of an existing node to join through, e.g. http://127.0.0.1:8080")
	)
	flag.Parse()

	if *id == "" {
		log.Fatal("kvnode: -id is required")
	}
	if *dataDir == "" {
		*dataDir = "./data/" + *id
	}
	if *raftAddr == "" {
		*raftAddr = *raftBind
	}
	if *httpAddr == "" {
		*httpAddr = *httpBind
	}
	if *grpcAddr == "" {
		*grpcAddr = *grpcBind
	}

	cfg := app.Config{
		Config: raftnode.Config{
			ID:        *id,
			RaftBind:  *raftBind,
			RaftAddr:  *raftAddr,
			HTTPAddr:  *httpAddr,
			GRPCAddr:  *grpcAddr,
			DataDir:   *dataDir,
			Bootstrap: *bootstrap,
		},
		HTTPBind: *httpBind,
		GRPCBind: *grpcBind,
	}

	node, err := app.Start(cfg)
	if err != nil {
		log.Fatalf("kvnode: start: %v", err)
	}
	log.Printf("kvnode: %s up (raft %s, http %s, grpc %s, data %s)",
		*id, *raftAddr, *httpAddr, *grpcAddr, *dataDir)

	if *join != "" {
		self := store.Peer{ID: *id, RaftAddr: *raftAddr, HTTPAddr: *httpAddr, GRPCAddr: *grpcAddr}
		if err := joinCluster(*join, self); err != nil {
			log.Fatalf("kvnode: join: %v", err)
		}
		log.Printf("kvnode: %s joined cluster via %s", *id, *join)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Printf("kvnode: %s shutting down", *id)
	if err := node.Shutdown(); err != nil {
		log.Fatalf("kvnode: shutdown: %v", err)
	}
}

// joinCluster asks an existing node to add this node as a voter, retrying
// while the seed node starts up or a leader is being elected.
func joinCluster(seedBaseURL string, self store.Peer) error {
	seedBaseURL = strings.TrimRight(seedBaseURL, "/")
	body, err := json.Marshal(self)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	deadline := time.Now().Add(2 * time.Minute)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Post(seedBaseURL+"/join", "application/json", bytes.NewReader(body))
		if err != nil {
			lastErr = err
		} else {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			lastErr = fmt.Errorf("join returned %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		}
		time.Sleep(1 * time.Second)
	}
	return fmt.Errorf("could not join via %s within 2m: %w", seedBaseURL, lastErr)
}
