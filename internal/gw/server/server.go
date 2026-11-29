package server

import (
	"HaystackAtHome/internal/gw/api"
	hashring "HaystackAtHome/internal/gw/hash_ring"
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type TaskHandler func(t *Task, w http.ResponseWriter, r *http.Request)

type HaystackServer struct {
	endpoint  string
	httpSrv   *http.Server
	hashRing  *hashring.HashRing
	metrics   *gwMetrics
	readiness readiness
}

func New(endpoint string, hashRing *hashring.HashRing) *HaystackServer {
	if endpoint == "" || hashRing == nil {
		return nil
	}
	return &HaystackServer{endpoint: endpoint, hashRing: hashRing, metrics: newGWMetrics()}
}

func (srv *HaystackServer) ReqHandler(w http.ResponseWriter, r *http.Request) {
	task, err := srv.CreateTask(r)
	switch err {
	case ErrNoSuchTask:
		w.WriteHeader(http.StatusNotImplemented)
		return
	case api.ErrBadRequest:
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	task.Handler(task, w, r)
}

// photoOp wraps the photo API handler of operation @op with business metrics.
func (srv *HaystackServer) photoOp(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		srv.ReqHandler(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		payload := rec.written
		if op == OpUpload {
			payload = r.ContentLength
		}
		srv.metrics.recordOperation(r.Context(), op, status, payload)
	}
}

func isProbe(r *http.Request) bool {
	return r.URL.Path == "/healthz" || r.URL.Path == "/readyz"
}

// Handler returns the HTTP handler of the gateway: the photo API described in
// api/openapi.yaml and the /healthz and /readyz probes. Requests are traced and
// measured with OpenTelemetry HTTP semantic conventions (probes are not traced).
func (srv *HaystackServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /{key}", srv.photoOp(OpUpload))
	mux.HandleFunc("GET /{key}", srv.photoOp(OpDownload))
	mux.HandleFunc("DELETE /{key}", srv.photoOp(OpDelete))
	mux.HandleFunc("GET /{$}", srv.photoOp(OpList))
	mux.HandleFunc("GET /healthz", srv.handleHealthz)
	mux.HandleFunc("GET /readyz", srv.handleReadyz)

	return otelhttp.NewHandler(mux, "haystack-gw",
		otelhttp.WithFilter(func(r *http.Request) bool { return !isProbe(r) }),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern // e.g. "PUT /{key}"
			}
			return r.Method
		}),
	)
}

func (srv *HaystackServer) RunServer() {
	srv.httpSrv = &http.Server{
		Addr:         srv.endpoint,
		Handler:      srv.Handler(),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	go func() {
		slog.Info("RunServer", "starting server on", srv.endpoint)
		if err := srv.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit
	slog.Info("Running server", "Received signal", sig)

	slog.Info("Running server: starting graceful shutdown...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := srv.httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("HTTP server forced shutdown: %v", err)
	}
}

func CheckSignature(task *Task, r *http.Request) error {
	sign, err := api.SignReq(r, task.SecretKey)
	if err != nil {
		slog.DebugContext(r.Context(), "Check signature", "Fail to sign req", err)
		task.Server.recordAuthError(r.Context(), err)
		return err
	}
	key := r.Header.Values("Signature")
	if len(key) != 1 {
		slog.DebugContext(r.Context(), "Failed to get signature header")
		task.Server.metricsOrNil().recordAuthFailure(r.Context(), AuthMissingCredentials)
		return api.ErrBadRequest
	}
	if sign != key[0] {
		slog.DebugContext(r.Context(), "Signature mismatch for", "req", r)
		slog.DebugContext(r.Context(), "Signature is", "sign", sign)
		task.Server.metricsOrNil().recordAuthFailure(r.Context(), AuthSignatureMismatch)
		return api.ErrSignMismatch
	}
	return nil
}

func (srv *HaystackServer) metricsOrNil() *gwMetrics {
	if srv == nil {
		return nil
	}
	return srv.metrics
}

func (srv *HaystackServer) recordAuthError(ctx context.Context, err error) {
	reason := AuthMissingCredentials
	if errors.Is(err, api.ErrTimeTooSkewed) {
		reason = AuthClockSkew
	}
	srv.metricsOrNil().recordAuthFailure(ctx, reason)
}

func getSecret(srv *HaystackServer, accessKey string) string {
	return "admin"
}
