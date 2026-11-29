package main

import (
	"HaystackAtHome/internal/build_version"
	app "HaystackAtHome/internal/ss"
	"HaystackAtHome/internal/ss/config"
	"HaystackAtHome/internal/telemetry"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"
)

const (
	LogErr = iota
	LogWarn
	LogInfo
	LogDebug
)

var (
	configFile = flag.String("config", "./config.toml", "Path to config file, default ./config.toml")
	logLevel   = flag.Int("log-level", 2, "0-3: 0 -- minimum, LogErr; 3 -- maximum, Log")
)

func main() {
	os.Exit(run())
}

func run() int {
	flag.Parse()
	var ll slog.Level
	switch *logLevel {
	case LogErr:
		ll = slog.LevelError
	case LogWarn:
		ll = slog.LevelWarn
	case LogInfo:
		ll = slog.LevelInfo
	case LogDebug:
		ll = slog.LevelDebug
	default:
		fmt.Printf("Unknown log level\n")
		return 1
	}

	// OpenTelemetry SDK: traces, metrics and logs exported with OTLP (see internal/telemetry).
	// service.instance.id defaults to the host name, OTEL_RESOURCE_ATTRIBUTES overrides it.
	instance, _ := os.Hostname()
	tel, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName:    "haystack-ss",
		ServiceVersion: build_version.Get(),
		InstanceID:     instance,
		LogLevel:       ll,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to set up telemetry: %v\n", err)
		return 1
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tel.Shutdown(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "failed to flush telemetry: %v\n", err)
		}
	}()
	logger := tel.Logger
	slog.SetDefault(logger)
	logger.Info("SS started", "version", build_version.Get(), "telemetry_export", tel.Enabled)

	var cfg config.Config
	if _, err := toml.DecodeFile(*configFile, &cfg); err != nil {
		logger.Error("failed to decode config file", "path", *configFile, "err", err)
		return 1
	}

	// Create context with cancellation for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		logger.Info("received signal, shutting down", "signal", sig)
		cancel()
	}()

	// Create and run the App
	srv, err := app.FromConfig(ctx, logger, &cfg)
	if err != nil {
		logger.Error("failed to create app from config", "err", err)
		return 1
	}

	logger.Info("starting StorageService", "addr", cfg.Server.Addr, "probes", cfg.Server.HTTPAddr, "storage", cfg.Storage.RootDir)

	if err := srv.Run(ctx); err != nil {
		logger.Error("app run failed", "err", err)
		return 1
	}

	logger.Info("SS shutdown complete")
	return 0
}
