package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"HaystackAtHome/internal/ss/fatal"
)

func TestProbeHandler(t *testing.T) {
	s, _ := newRecoverTestServer(t)
	h := s.probeHandler()

	get := func(path string) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w.Code
	}

	if code := get("/healthz"); code != http.StatusOK {
		t.Fatalf("/healthz: %d", code)
	}
	if code := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before serving: %d, want 503", code)
	}
	s.ready.Store(true)
	if code := get("/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz while serving: %d, want 200", code)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()
	return l.Addr().String()
}

// Readiness follows the server lifecycle: ready while serving, probes stop with the server.
func TestProbesLifecycle(t *testing.T) {
	httpAddr := freeAddr(t)
	s, err := New(Config{Addr: freeAddr(t), HTTPAddr: httpAddr}, noopService{}, nil, fatal.NewReporter(nil))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.ListenAndServe(ctx) }()

	url := fmt.Sprintf("http://%s/readyz", httpAddr)
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(url)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("/readyz never became 200: %d %s", resp.StatusCode, body)
			}
		} else if time.Now().After(deadline) {
			t.Fatalf("/readyz unreachable: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServe: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("server did not stop")
	}
	if s.ready.Load() {
		t.Fatalf("still ready after shutdown")
	}
	if _, err := http.Get(url); err == nil {
		t.Fatalf("probes server still serving after shutdown")
	}
}
