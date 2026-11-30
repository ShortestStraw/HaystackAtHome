package main

import (
	"HaystackAtHome/internal/build_version"
	"HaystackAtHome/internal/gw/config"
	hashring "HaystackAtHome/internal/gw/hash_ring"
	"HaystackAtHome/internal/gw/server"
	"HaystackAtHome/internal/telemetry"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"
)

const (
	LogErr = iota
	LogWarn
	LogInfo
	LogDebug
)

var (
	name       = flag.String("name", "", "Name of the server to search in config")
	isSecure   = flag.Bool("secure", false, "Connection uses TLS if true, else plain TCP")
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
		fmt.Printf("Unknown log level")
		return 1
	}

	// OpenTelemetry SDK: traces, metrics and logs exported with OTLP (see internal/telemetry)
	tel, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName:    "haystack-gw",
		ServiceVersion: build_version.Get(),
		InstanceID:     *name,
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
	slog.SetDefault(tel.Logger)
	slog.Info("GW started", "version", build_version.Get(), "telemetry_export", tel.Enabled)

	cfg := config.New(*configFile)
	if cfg == nil {
		slog.Error("Starting", "failed to read config", *configFile)
		return 1
	}
	connMap, err := hashring.ConnMapFromConfig(cfg)
	if err != nil {
		slog.Error("Starting", "failed to create connection map", err)
		return 1
	}
	ring := hashring.NewMd5Ring(connMap)
	if ring == nil {
		slog.Error("Starting failed to create hashring")
		return 1
	}
	slog.Debug("Starting", "Config", cfg.String())
	serv, ok := cfg.ApiServers[*name]
	if !ok {
		slog.Error("Starting", "No such service in configuration", *name)
		return 1
	}
	srv := server.New(serv.Endpoint, ring)
	srv.RunServer()
	return 0
}
