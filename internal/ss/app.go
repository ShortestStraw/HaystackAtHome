package app

import (
	conf "HaystackAtHome/internal/ss/config"
	"HaystackAtHome/internal/ss/fatal"
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/server"
	"HaystackAtHome/internal/ss/service"
	"HaystackAtHome/internal/ss/storage"

	"go.opentelemetry.io/otel"
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"
)

// fatalExitTimeout bounds graceful shutdown after a fatal error, then the process exits immediately.
var fatalExitTimeout = 30 * time.Second

type App struct {
	logger   *slog.Logger
	stor     models.Storage
	service  models.Service
	server   models.Server
	fatal    *fatal.Reporter
	exit     func(code int) // os.Exit, replaced in tests
}

func FromConfig(ctx context.Context, logger *slog.Logger, cfg *conf.Config) (*App, error) {
	if logger == nil {
		return nil, models.NewErrInvalidParams("app must be started with configured logger")
	}

	// shared by all components, a reported fatal error makes the app exit (see Run)
	rep := fatal.NewReporter(logger.With("fatal", true))

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("failed to validate config: %v", err)	
	}

	opts := make([]storage.Option, 0, 4)
	if cfg.Storage.Checksumming {
		opts = append(opts, storage.WithObjectChecksumming())
		logger.Info("Using storage checksumming")
	}

	if cfg.Storage.Buffering > 0 {
		opts = append(opts, storage.WithVolumeWriteBuffering(uint64(cfg.Storage.Buffering)))
		logger.Info("Using storage write buggering", "bufSize", cfg.Storage.Buffering)
	}

	opts = append(opts, storage.WithLogger(logger.With("storage", cfg.Storage.RootDir)))
	opts = append(opts, storage.WithFatalReporter(rep))

	// OpenTelemetry instruments of the global meter provider (no-op unless telemetry export is set up)
	storageMetrics, err := storage.NewStorageMetrics(otel.Meter("HaystackAtHome/ss"))
	if err != nil {
		return nil, err
	}
	opts = append(opts, storage.WithMetrics(storageMetrics))

	stor, err := storage.Open(ctx, cfg.Storage.RootDir, opts...)
	if err != nil {
		logger.Error("Failed to open storage", "err", err)
		return nil, fmt.Errorf("failed to open storage: %v", err)
	}

	if cfg.Service.VolNum > 0 {
		existing, err := stor.ListVolumes(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to list volumes: %v", err)
		}
		have := make(map[uint64]struct{}, len(existing))
		for _, v := range existing {
			have[v.Key] = struct{}{}
		}
		for i := 0; i < cfg.Service.VolNum; i++ {
			if _, ok := have[uint64(i)]; ok {
				continue
			}
			if _, err := stor.AddVolume(ctx, strconv.Itoa(i), cfg.Service.VolMaxSize); err != nil {
				return nil, fmt.Errorf("failed to create volume %d: %v", i, err)
			}
			logger.Info("Created volume", "id", i, "maxSize", cfg.Service.VolMaxSize)
		}
	}

	svcOpts := make([]service.Option, 0, 4)

	if cfg.Service.Uid != 0 {
		svcOpts = append(svcOpts, service.WithUID(cfg.Service.Uid))
	}

	svcOpts = append(svcOpts, service.WithLogger(logger.With("svc", "run")))
	svcOpts = append(svcOpts, service.WithFatalReporter(rep))
	svcOpts = append(svcOpts, service.WithServiceFeatures(
		models.ServiceFeatures{Checksum: cfg.Storage.Checksumming},
	))
	svcOpts = append(svcOpts, service.WithMemoryLimit(cfg.Service.MemLimit))
	svcOpts = append(svcOpts, service.WithAllocatorRR())
	if cfg.Service.CompactInterval > 0 {
		svcOpts = append(svcOpts, service.WithCompaction(
			cfg.Service.CompactInterval, cfg.Service.CompactThreshold, cfg.Service.CompactMinBytes,
		))
		logger.Info("Using background compaction", "interval", cfg.Service.CompactInterval,
			"threshold", cfg.Service.CompactThreshold, "minBytes", cfg.Service.CompactMinBytes)
	}

	svc, err := service.New(ctx, stor, svcOpts...)
	if err != nil {
		logger.Error("failed to create service", "err", err)
		return nil, fmt.Errorf("failed to create service: %v", err)
	}

	if err := svc.InitObjTable(ctx); err != nil {
		logger.Error("failed to initialise object table", "err", err)
		return nil, fmt.Errorf("failed to init object table: %v", err)
	}

	srv, err := server.New(cfg.Server, svc, logger.With("server", cfg.Server.Addr), rep)
	if err != nil {
		return nil, fmt.Errorf("failed to create server: %v", err)
	}

	return &App{
		logger:  logger,
		stor:    stor,
		service: svc,
		server:  srv,
		fatal:   rep,
		exit:    os.Exit,
	}, nil
}

// Run serves until @ctx is cancelled or a fatal error is reported, then shuts the
// app down. After a fatal error it returns the fatal error, so the caller must exit
// with non-zero code; if the graceful shutdown does not finish in fatalExitTimeout
// the process exits immediately with code 1.
func (app *App) Run(ctx context.Context) error {
	srvCtx, stopServing := context.WithCancel(ctx)
	defer stopServing()

	app.fatal.Go("fatal error watcher", func() {
		select {
		case <-app.fatal.Done():
			app.logger.Error("shutting down after fatal error", "timeout", fatalExitTimeout)
			time.AfterFunc(fatalExitTimeout, func() {
				app.logger.Error("graceful shutdown after fatal error did not finish in time, exiting immediately")
				app.exit(1)
			})
			stopServing()
		case <-srvCtx.Done():
		}
	})

	err := app.server.ListenAndServe(srvCtx)
	if err != nil {
		app.logger.Error("failed shutdown server", "err", err)
	}

	exit_ctx, cancel := context.WithTimeout(context.Background(), time.Second * 30)
	defer cancel()

	if err1 := app.service.Stop(exit_ctx); err1 != nil {
		app.logger.Error("failed shutdown service", "err", err1)
	}

	if	err2 := app.stor.Close(exit_ctx); err2 != nil {
		app.logger.Error("failed shutdown storage", "err", err2)
	}

	// also catches a fatal error reported during shutdown
	if ferr := app.fatal.Err(); ferr != nil {
		return ferr
	}
	return err
}