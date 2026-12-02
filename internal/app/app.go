// Package app wires a Raft node to its HTTP and gRPC front ends. Both the
// kvnode binary and the integration tests start nodes through here.
package app

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/pranith27/distributed-kv-store/api/kvpb"
	"github.com/pranith27/distributed-kv-store/internal/grpcapi"
	"github.com/pranith27/distributed-kv-store/internal/httpapi"
	"github.com/pranith27/distributed-kv-store/internal/kvservice"
	"github.com/pranith27/distributed-kv-store/internal/raftnode"
)

// Config is the full node configuration: Raft settings plus the client API
// bind addresses. The advertised HTTP/gRPC addresses live in raftnode.Config
// (they are what peers use for forwarding); the bind addresses are where the
// servers actually listen.
type Config struct {
	raftnode.Config

	HTTPBind string
	GRPCBind string
}

// App is a fully running node.
type App struct {
	cfg     Config
	node    *raftnode.Node
	svc     *kvservice.Service
	httpSrv *http.Server
	grpcSrv *grpc.Server
	grpcAPI *grpcapi.Server

	httpListener net.Listener
	grpcListener net.Listener

	shutdownOnce sync.Once
	shutdownErr  error
}

// Start brings up Raft, then the HTTP and gRPC servers.
func Start(cfg Config) (*App, error) {
	if cfg.HTTPBind == "" {
		cfg.HTTPBind = cfg.HTTPAddr
	}
	if cfg.GRPCBind == "" {
		cfg.GRPCBind = cfg.GRPCAddr
	}

	node, err := raftnode.Start(cfg.Config)
	if err != nil {
		return nil, err
	}
	svc := kvservice.New(node)

	a := &App{cfg: cfg, node: node, svc: svc}

	httpListener, err := net.Listen("tcp", cfg.HTTPBind)
	if err != nil {
		node.Shutdown()
		return nil, fmt.Errorf("listen http %s: %w", cfg.HTTPBind, err)
	}
	a.httpListener = httpListener
	a.httpSrv = &http.Server{
		Handler:           httpapi.New(svc).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = a.httpSrv.Serve(httpListener)
	}()

	grpcListener, err := net.Listen("tcp", cfg.GRPCBind)
	if err != nil {
		_ = a.httpSrv.Close()
		node.Shutdown()
		return nil, fmt.Errorf("listen grpc %s: %w", cfg.GRPCBind, err)
	}
	a.grpcListener = grpcListener
	a.grpcAPI = grpcapi.New(svc)
	a.grpcSrv = grpc.NewServer()
	kvpb.RegisterKVStoreServer(a.grpcSrv, a.grpcAPI)
	go func() {
		_ = a.grpcSrv.Serve(grpcListener)
	}()

	return a, nil
}

// Shutdown gracefully stops the API servers and then Raft. It is idempotent.
func (a *App) Shutdown() error {
	a.shutdownOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = a.httpSrv.Shutdown(ctx)
		a.grpcSrv.GracefulStop()
		a.grpcAPI.Close()
		a.shutdownErr = a.node.Shutdown()
	})
	return a.shutdownErr
}

// Node returns the Raft node.
func (a *App) Node() *raftnode.Node { return a.node }

// Service returns the service layer.
func (a *App) Service() *kvservice.Service { return a.svc }

// HTTPAddr returns the address the HTTP server is actually listening on.
func (a *App) HTTPAddr() string { return a.httpListener.Addr().String() }

// GRPCAddr returns the address the gRPC server is actually listening on.
func (a *App) GRPCAddr() string { return a.grpcListener.Addr().String() }
