package server

import (
	"context"
	"errors"
	"net/http"
	"time"
)

const probeShutdownTimeout = 5 * time.Second

// probeHandler serves the SS physical state probes:
//   - /healthz (liveness): the process is up and serving HTTP;
//   - /readyz (readiness): storage is opened, the object index is built and the
//     gRPC server accepts requests; turns 503 as soon as shutdown begins.
func (s *Server) probeHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !s.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"not_ready"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
	return mux
}

// startProbes starts the probes HTTP server if it is configured and returns its stop function.
func (s *Server) startProbes() (func(), error) {
	if s.cfg.HTTPAddr == "" {
		return func() {}, nil
	}
	hs := &http.Server{
		Addr:              s.cfg.HTTPAddr,
		Handler:           s.probeHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 1)
	s.fatal.Go("SS probes server", func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	})
	// surface immediate bind errors
	select {
	case err := <-errCh:
		if err != nil {
			return nil, err
		}
	case <-time.After(100 * time.Millisecond):
	}
	if s.logg != nil {
		s.logg.Info("probes server listening", "addr", s.cfg.HTTPAddr)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), probeShutdownTimeout)
		defer cancel()
		_ = hs.Shutdown(ctx)
	}, nil
}
