// Package grpcapi exposes the key-value store over gRPC. Like the HTTP
// front end, requests that land on a follower are forwarded to the leader,
// so clients can talk to any node.
package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pranith27/distributed-kv-store/api/kvpb"
	"github.com/pranith27/distributed-kv-store/internal/kvservice"
)

// forwardedKey is a gRPC metadata key marking requests that have already
// been forwarded once, preventing forwarding loops.
const forwardedKey = "x-kv-forwarded"

// Server implements kvpb.KVStoreServer.
type Server struct {
	kvpb.UnimplementedKVStoreServer

	svc *kvservice.Service

	mu      sync.Mutex
	clients map[string]kvpb.KVStoreClient
	conns   map[string]*grpc.ClientConn
}

// New returns a gRPC server implementation bound to svc.
func New(svc *kvservice.Service) *Server {
	return &Server{
		svc:     svc,
		clients: make(map[string]kvpb.KVStoreClient),
		conns:   make(map[string]*grpc.ClientConn),
	}
}

// Close releases any peer connections opened for forwarding.
func (s *Server) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for addr, conn := range s.conns {
		_ = conn.Close()
		delete(s.conns, addr)
		delete(s.clients, addr)
	}
}

func (s *Server) clientFor(addr string) (kvpb.KVStoreClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if client, ok := s.clients[addr]; ok {
		return client, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	client := kvpb.NewKVStoreClient(conn)
	s.clients[addr] = client
	s.conns[addr] = conn
	return client, nil
}

func alreadyForwarded(ctx context.Context) bool {
	md, ok := metadata.FromIncomingContext(ctx)
	return ok && len(md.Get(forwardedKey)) > 0
}

func forwardContext(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, forwardedKey, "1")
}

// notLeaderOrForward decides, for an ErrNotLeader, whether to forward. It
// returns the leader's gRPC client when forwarding is possible.
func (s *Server) forwardClient(ctx context.Context, err error) (kvpb.KVStoreClient, error) {
	var notLeader *kvservice.ErrNotLeader
	if !errors.As(err, &notLeader) {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notLeader.HasLeader || notLeader.Leader.GRPCAddr == "" || alreadyForwarded(ctx) {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	client, dialErr := s.clientFor(notLeader.Leader.GRPCAddr)
	if dialErr != nil {
		return nil, status.Errorf(codes.Unavailable, "dial leader %s: %v", notLeader.Leader.GRPCAddr, dialErr)
	}
	return client, nil
}

// Put stores a value under a key, replicated through Raft.
func (s *Server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	var ttl time.Duration
	if req.GetTtlSeconds() > 0 {
		ttl = time.Duration(req.GetTtlSeconds()) * time.Second
	}
	err := s.svc.Put(req.GetKey(), req.GetValue(), ttl)
	if err == nil {
		return &kvpb.PutResponse{Stored: true}, nil
	}
	client, ferr := s.forwardClient(ctx, err)
	if ferr != nil {
		return nil, ferr
	}
	return client.Put(forwardContext(ctx), req)
}

// Get returns the value for a key using a linearizable leader read.
func (s *Server) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	value, found, err := s.svc.Get(req.GetKey())
	if err == nil {
		return &kvpb.GetResponse{Found: found, Value: value}, nil
	}
	client, ferr := s.forwardClient(ctx, err)
	if ferr != nil {
		return nil, ferr
	}
	return client.Get(forwardContext(ctx), req)
}

// Delete removes a key, replicated through Raft.
func (s *Server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	deleted, err := s.svc.Delete(req.GetKey())
	if err == nil {
		return &kvpb.DeleteResponse{Deleted: deleted}, nil
	}
	client, ferr := s.forwardClient(ctx, err)
	if ferr != nil {
		return nil, ferr
	}
	return client.Delete(forwardContext(ctx), req)
}

// ClusterStatus reports the leader and peers as seen by this node.
func (s *Server) ClusterStatus(ctx context.Context, _ *kvpb.ClusterStatusRequest) (*kvpb.ClusterStatusResponse, error) {
	st, err := s.svc.ClusterStatus()
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("cluster status: %v", err))
	}
	resp := &kvpb.ClusterStatusResponse{
		State:    st.State,
		LeaderId: st.LeaderID,
	}
	for _, p := range st.Peers {
		resp.Peers = append(resp.Peers, &kvpb.Peer{
			Id:       p.ID,
			RaftAddr: p.RaftAddr,
			HttpAddr: p.HTTPAddr,
			GrpcAddr: p.GRPCAddr,
			IsLeader: p.ID == st.LeaderID,
		})
	}
	return resp, nil
}
