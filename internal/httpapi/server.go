// Package httpapi exposes the key-value store over HTTP/JSON.
//
//	PUT    /kv/{key}     {"value": "...", "ttl_seconds": 60}  -> 200
//	GET    /kv/{key}                                          -> 200 / 404
//	DELETE /kv/{key}                                          -> 200
//	GET    /health                                            -> 200
//	GET    /cluster                                           -> 200
//	POST   /join         {"id": ..., "raft_addr": ..., ...}   -> 200
//	DELETE /peers/{id}                                        -> 200
//
// Requests that land on a follower are transparently forwarded to the
// leader, so clients can talk to any node.
package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/pranith27/distributed-kv-store/internal/kvservice"
	"github.com/pranith27/distributed-kv-store/internal/store"
)

// forwardedHeader marks requests that have already been forwarded once, so a
// node that is still not the leader answers 503 instead of looping.
const forwardedHeader = "X-KV-Forwarded"

// Server is the HTTP front end.
type Server struct {
	svc    *kvservice.Service
	client *http.Client
	mux    *http.ServeMux
}

// New builds the HTTP handler for svc.
func New(svc *kvservice.Service) *Server {
	s := &Server{
		svc:    svc,
		client: &http.Client{Timeout: 10 * time.Second},
		mux:    http.NewServeMux(),
	}
	s.mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	s.mux.HandleFunc("GET /kv/{key}", s.handleGet)
	s.mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /cluster", s.handleCluster)
	s.mux.HandleFunc("POST /join", s.handleJoin)
	s.mux.HandleFunc("DELETE /peers/{id}", s.handleRemovePeer)
	return s
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

type putRequest struct {
	Value      string `json:"value"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
}

type kvResponse struct {
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	Found bool   `json:"found"`
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: "+err.Error())
		return
	}
	var req putRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	var ttl time.Duration
	if req.TTLSeconds > 0 {
		ttl = time.Duration(req.TTLSeconds) * time.Second
	}
	err = s.svc.Put(key, []byte(req.Value), ttl)
	if err != nil {
		s.handleServiceError(w, r, body, err)
		return
	}
	writeJSON(w, http.StatusOK, kvResponse{Key: key, Found: true})
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	value, found, err := s.svc.Get(key)
	if err != nil {
		s.handleServiceError(w, r, nil, err)
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, kvResponse{Key: key, Found: false})
		return
	}
	writeJSON(w, http.StatusOK, kvResponse{Key: key, Value: string(value), Found: true})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	deleted, err := s.svc.Delete(key)
	if err != nil {
		s.handleServiceError(w, r, nil, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "deleted": deleted})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	status, err := s.svc.ClusterStatus()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ok",
		"node_id":   s.svc.Node().ID(),
		"state":     status.State,
		"leader_id": status.LeaderID,
	})
}

func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	status, err := s.svc.ClusterStatus()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	type peerJSON struct {
		ID       string `json:"id"`
		RaftAddr string `json:"raft_addr"`
		HTTPAddr string `json:"http_addr"`
		GRPCAddr string `json:"grpc_addr"`
		IsLeader bool   `json:"is_leader"`
	}
	peers := make([]peerJSON, 0, len(status.Peers))
	for _, p := range status.Peers {
		peers = append(peers, peerJSON{
			ID:       p.ID,
			RaftAddr: p.RaftAddr,
			HTTPAddr: p.HTTPAddr,
			GRPCAddr: p.GRPCAddr,
			IsLeader: p.ID == status.LeaderID,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id":   s.svc.Node().ID(),
		"state":     status.State,
		"leader_id": status.LeaderID,
		"peers":     peers,
	})
}

func (s *Server) handleJoin(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: "+err.Error())
		return
	}
	var peer store.Peer
	if err := json.Unmarshal(body, &peer); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if peer.ID == "" || peer.RaftAddr == "" {
		writeError(w, http.StatusBadRequest, "id and raft_addr are required")
		return
	}
	if err := s.svc.Join(peer); err != nil {
		s.handleServiceError(w, r, body, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"joined": peer.ID})
}

func (s *Server) handleRemovePeer(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.svc.Remove(id); err != nil {
		s.handleServiceError(w, r, nil, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"removed": id})
}

// handleServiceError forwards the request to the leader when this node is a
// follower, and otherwise reports the failure.
func (s *Server) handleServiceError(w http.ResponseWriter, r *http.Request, body []byte, err error) {
	var notLeader *kvservice.ErrNotLeader
	if errors.As(err, &notLeader) {
		if notLeader.HasLeader && notLeader.Leader.HTTPAddr != "" && r.Header.Get(forwardedHeader) == "" {
			if s.forward(w, r, body, notLeader.Leader.HTTPAddr) {
				return
			}
		}
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
}

// forward proxies the request to the leader's HTTP API and relays the
// response. It reports whether the proxy attempt was made; transport
// failures are written as 502.
func (s *Server) forward(w http.ResponseWriter, r *http.Request, body []byte, leaderHTTPAddr string) bool {
	url := "http://" + leaderHTTPAddr + r.URL.RequestURI()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, url, reader)
	if err != nil {
		writeError(w, http.StatusBadGateway, "build forward request: "+err.Error())
		return true
	}
	req.Header.Set(forwardedHeader, "1")
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("forward to leader %s: %v", leaderHTTPAddr, err))
		return true
	}
	defer resp.Body.Close()
	for name, values := range resp.Header {
		if strings.EqualFold(name, "Content-Length") {
			continue
		}
		for _, v := range values {
			w.Header().Add(name, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
	return true
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{"error": message})
}
