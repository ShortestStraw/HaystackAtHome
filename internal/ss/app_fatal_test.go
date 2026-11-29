package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	conf "HaystackAtHome/internal/ss/config"
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/server"
	"HaystackAtHome/internal/ss/service"
	"HaystackAtHome/internal/ss/storage"
)

func fatalTestApp(t *testing.T) *App {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	l.Close()

	cfg := conf.Default()
	cfg.Storage = storage.Config{RootDir: t.TempDir(), Checksumming: true}
	cfg.Service = service.Config{VolNum: 2, VolMaxSize: 16 * 1024 * 1024, MemLimit: 1024 * 1024, Uid: 42}
	cfg.Server = server.Config{Addr: addr}

	a, err := FromConfig(t.Context(), slog.New(slog.NewTextHandler(io.Discard, nil)), &cfg)
	if err != nil {
		t.Fatalf("FromConfig: %v", err)
	}
	a.exit = func(code int) { t.Errorf("unexpected immediate exit with code %d", code) }
	return a
}

// A reported fatal error shuts the app down gracefully and Run returns it, so main exits non-zero.
func TestRunReturnsFatalError(t *testing.T) {
	a := fatalTestApp(t)

	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(context.Background()) }()

	time.Sleep(50 * time.Millisecond) // let the server start serving
	a.fatal.Report(errors.New("index out of sync"))

	select {
	case err := <-runErr:
		if !errors.Is(err, &models.ErrFatal{}) {
			t.Fatalf("Run: got %v, want fatal error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Run did not return after fatal error")
	}
}

// A panic in a background task is reported as fatal error and makes the app exit.
func TestRunReturnsOnBackgroundPanic(t *testing.T) {
	a := fatalTestApp(t)

	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(context.Background()) }()

	time.Sleep(50 * time.Millisecond)
	a.fatal.Go("test background task", func() { panic("boom") })

	select {
	case err := <-runErr:
		if !errors.Is(err, &models.ErrFatal{}) {
			t.Fatalf("Run: got %v, want fatal error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Run did not return after background panic")
	}
}

// server that ignores cancellation: graceful shutdown never finishes
type hangingServer struct {
	release chan struct{}
}

func (s *hangingServer) ListenAndServe(ctx context.Context) error {
	<-s.release
	return nil
}

// If graceful shutdown after a fatal error does not finish in time, the process exits immediately.
func TestFatalExitsImmediatelyWhenShutdownHangs(t *testing.T) {
	a := fatalTestApp(t)
	hs := &hangingServer{release: make(chan struct{})}
	a.server = hs
	exitCode := make(chan int, 1)
	a.exit = func(code int) { exitCode <- code }

	saved := fatalExitTimeout
	fatalExitTimeout = 100 * time.Millisecond
	defer func() { fatalExitTimeout = saved }()

	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(context.Background()) }()
	a.fatal.Report(errors.New("cannot continue"))

	select {
	case code := <-exitCode:
		if code != 1 {
			t.Fatalf("exit code: got %d, want 1", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("process did not exit after graceful shutdown timeout")
	}

	close(hs.release) // let Run finish to clean up
	if err := <-runErr; !errors.Is(err, &models.ErrFatal{}) {
		t.Fatalf("Run: got %v, want fatal error", err)
	}
}
