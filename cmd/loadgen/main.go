/*
loadgen generates photo API traffic against the gateway.

CI/CD pattern: before sending any traffic it polls the gateway readiness probe
(GET /readyz) until it answers HTTP 200, so a deployment that is still starting
is never reported as failing tests. If the gateway is not ready within
-ready-timeout loadgen exits with code 1.

Traffic mix (per request): upload 30%, download 45%, delete 10%, list 5% and
10% of deliberately bad requests (download of a missing photo, forged
signature, oversized upload) so every business outcome shows up in telemetry.
Requests are traced (otelhttp client), so traces start in loadgen.
*/
package main

import (
	"HaystackAtHome/internal/build_version"
	"HaystackAtHome/internal/gw/api"
	"HaystackAtHome/internal/telemetry"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

var (
	target       = flag.String("target", envOr("LOADGEN_TARGET", "http://localhost:8080"), "gateway base URL")
	readyTimeout = flag.Duration("ready-timeout", 3*time.Minute, "how long to wait for GET /readyz == 200")
	rps          = flag.Float64("rps", 20, "requests per second")
	workers      = flag.Int("workers", 8, "concurrent workers")
	duration     = flag.Duration("duration", 0, "how long to generate load, 0 = until stopped")
	secret       = flag.String("secret", "admin", "access key and secret")
	maxPhoto     = flag.Int("max-photo-size", 512<<10, "max generated photo size in bytes")
)

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	os.Exit(run())
}

func run() int {
	flag.Parse()
	tel, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName:    "haystack-loadgen",
		ServiceVersion: build_version.Get(),
		LogLevel:       slog.LevelInfo,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to set up telemetry: %v\n", err)
		return 1
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tel.Shutdown(ctx)
	}()
	log := tel.Logger
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	if err := waitReady(ctx, log, *target+"/readyz", *readyTimeout); err != nil {
		log.Error("gateway is not ready, load is not started", "target", *target, "err", err)
		return 1
	}

	lg := &loadgen{
		target: *target,
		client: &http.Client{
			// span name is the HTTP method, as HTTP client semantic conventions require
			Transport: otelhttp.NewTransport(http.DefaultTransport,
				otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method })),
			Timeout: 30 * time.Second,
		},
		log:    log,
	}
	log.Info("gateway is ready, starting load", "target", *target, "rps", *rps, "workers", *workers)
	lg.run(ctx, *rps, *workers)
	log.Info("load finished", "requests", lg.total, "failed", lg.failed)
	return 0
}

// waitReady polls @url until it answers 200 or @timeout expires.
func waitReady(ctx context.Context, log *slog.Logger, url string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client := &http.Client{Timeout: 2 * time.Second}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for attempt := 1; ; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := client.Do(req)
		if err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				log.Info("readiness probe succeeded", "url", url, "attempt", attempt)
				return nil
			}
			log.Info("waiting for readiness", "url", url, "attempt", attempt, "status", resp.StatusCode, "body", string(body))
		} else {
			log.Info("waiting for readiness", "url", url, "attempt", attempt, "err", err.Error())
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("readiness probe did not return 200 within %s: %w", timeout, ctx.Err())
		case <-tick.C:
		}
	}
}

type loadgen struct {
	target string
	client *http.Client
	log    *slog.Logger

	mu     sync.Mutex
	keys   []uint64 // uploaded and not deleted photos
	total  int
	failed int
}

func (lg *loadgen) run(ctx context.Context, rps float64, workers int) {
	jobs := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for range jobs {
				lg.one(ctx, rng)
			}
		}(time.Now().UnixNano() + int64(i))
	}
	tick := time.NewTicker(time.Duration(float64(time.Second) / rps))
	defer tick.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-tick.C:
			select {
			case jobs <- struct{}{}:
			default: // all workers are busy, skip the tick instead of piling up
			}
		}
	}
	close(jobs)
	wg.Wait()
}

func (lg *loadgen) randomKey(rng *rand.Rand) (uint64, bool) {
	lg.mu.Lock()
	defer lg.mu.Unlock()
	if len(lg.keys) == 0 {
		return 0, false
	}
	return lg.keys[rng.Intn(len(lg.keys))], true
}

func (lg *loadgen) takeKey(rng *rand.Rand) (uint64, bool) {
	lg.mu.Lock()
	defer lg.mu.Unlock()
	if len(lg.keys) == 0 {
		return 0, false
	}
	i := rng.Intn(len(lg.keys))
	k := lg.keys[i]
	lg.keys[i] = lg.keys[len(lg.keys)-1]
	lg.keys = lg.keys[:len(lg.keys)-1]
	return k, true
}

func (lg *loadgen) one(ctx context.Context, rng *rand.Rand) {
	p := rng.Intn(100)
	switch {
	case p < 30:
		lg.upload(ctx, rng, rng.Uint64()>>1, 1+rng.Intn(*maxPhoto), false)
	case p < 75:
		if k, ok := lg.randomKey(rng); ok {
			lg.download(ctx, k, false)
		} else {
			lg.upload(ctx, rng, rng.Uint64()>>1, 1+rng.Intn(*maxPhoto), false)
		}
	case p < 85:
		if k, ok := lg.takeKey(rng); ok {
			lg.delete(ctx, k)
		}
	case p < 90:
		lg.list(ctx)
	case p < 95:
		lg.download(ctx, rng.Uint64()>>1, false) // photo that does not exist: 404
	case p < 98:
		if k, ok := lg.randomKey(rng); ok {
			lg.download(ctx, k, true) // forged signature: 401
		}
	default:
		lg.upload(ctx, rng, rng.Uint64()>>1, maxPhotoSize+1, false) // too large: 413
	}
}

// maxPhotoSize mirrors the gateway photo size limit (5 MiB).
const maxPhotoSize = 5 * 1024 * 1024

func (lg *loadgen) do(ctx context.Context, method, path string, body []byte, forge bool) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, lg.target+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("x-date", time.Now().UTC().Format(time.RFC3339))
	req.Header.Set("AccessKey", *secret)
	if method == http.MethodPut {
		sum := md5.Sum(body)
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Etag", hex.EncodeToString(sum[:]))
		req.ContentLength = int64(len(body))
	}
	sign, err := api.SignReq(req, *secret)
	if err != nil {
		return 0, err
	}
	if forge {
		sign = "0" + sign[1:]
	}
	req.Header.Set("Signature", sign)
	resp, err := lg.client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, nil
}

func (lg *loadgen) account(ctx context.Context, op string, status int, err error, expected ...int) {
	ok := err == nil && status >= 200 && status < 300
	for _, e := range expected {
		ok = ok || status == e
	}
	lg.mu.Lock()
	lg.total++
	if !ok {
		lg.failed++
	}
	lg.mu.Unlock()
	if !ok && ctx.Err() == nil {
		lg.log.WarnContext(ctx, "request failed", "op", op, "status", status, "err", err)
	}
}

func (lg *loadgen) upload(ctx context.Context, rng *rand.Rand, key uint64, size int, forge bool) {
	body := make([]byte, size)
	rng.Read(body)
	status, err := lg.do(ctx, http.MethodPut, "/"+strconv.FormatUint(key, 10), body, forge)
	lg.account(ctx, "upload", status, err, http.StatusRequestEntityTooLarge)
	if err == nil && status == http.StatusOK {
		lg.mu.Lock()
		lg.keys = append(lg.keys, key)
		lg.mu.Unlock()
	}
}

func (lg *loadgen) download(ctx context.Context, key uint64, forge bool) {
	status, err := lg.do(ctx, http.MethodGet, "/"+strconv.FormatUint(key, 10), nil, forge)
	lg.account(ctx, "download", status, err, http.StatusNotFound, http.StatusUnauthorized)
}

func (lg *loadgen) delete(ctx context.Context, key uint64) {
	status, err := lg.do(ctx, http.MethodDelete, "/"+strconv.FormatUint(key, 10), nil, false)
	lg.account(ctx, "delete", status, err, http.StatusNotFound)
}

func (lg *loadgen) list(ctx context.Context) {
	status, err := lg.do(ctx, http.MethodGet, "/", nil, false)
	lg.account(ctx, "list", status, err)
}
