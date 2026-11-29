package server

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"HaystackAtHome/internal/transport"
)

const (
	readinessCheckTimeout = 1 * time.Second
	readinessCacheTTL     = 2 * time.Second
)

// readiness reports whether the gateway can serve the photo API: every storage
// node of the hash ring must answer GetServiceInfo, otherwise requests for the
// keys it owns would fail. Results are cached for readinessCacheTTL so probes
// do not load storage nodes.
type readiness struct {
	mu      sync.Mutex
	checked time.Time
	ready   bool
	nodes   map[string]string // endpoint -> "ok" or error
}

func (srv *HaystackServer) checkReadiness(ctx context.Context) (bool, map[string]string) {
	rd := &srv.readiness
	rd.mu.Lock()
	defer rd.mu.Unlock()
	if time.Since(rd.checked) < readinessCacheTTL {
		return rd.ready, rd.nodes
	}

	ready := true
	nodes := make(map[string]string)
	if srv.hashRing == nil || srv.hashRing.GetServer(0) == nil {
		ready = false
		nodes["ring"] = "no storage nodes configured"
	} else {
		for idx := 0; ; idx++ {
			client := srv.hashRing.GetServer(idx)
			if client == nil {
				break
			}
			name := srv.hashRing.GetEndpoint(idx)
			cctx, cancel := context.WithTimeout(ctx, readinessCheckTimeout)
			_, err := client.GetServiceInfo(cctx, &transport.GetServiceInfoReq{})
			cancel()
			if err != nil {
				ready = false
				nodes[name] = err.Error()
			} else {
				nodes[name] = "ok"
			}
		}
	}
	rd.checked, rd.ready, rd.nodes = time.Now(), ready, nodes
	return ready, nodes
}

// handleHealthz is the liveness probe: the process is up and serving HTTP.
func (srv *HaystackServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// handleReadyz is the readiness probe: 200 when all storage nodes are reachable, 503 otherwise.
func (srv *HaystackServer) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ready, nodes := srv.checkReadiness(r.Context())
	status, code := "ready", http.StatusOK
	if !ready {
		status, code = "not_ready", http.StatusServiceUnavailable
	}
	body, _ := json.Marshal(map[string]any{"status": status, "storage_nodes": nodes})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}
