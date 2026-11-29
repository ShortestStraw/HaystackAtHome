/*
Package telemetry sets up OpenTelemetry SDK (traces, metrics, logs) for
HaystackAtHome services.

All telemetry is exported with OTLP/gRPC to an OpenTelemetry Collector.
Configuration follows the standard OpenTelemetry environment variables, e.g.

	OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317  enables export
	OTEL_SERVICE_NAME, OTEL_RESOURCE_ATTRIBUTES             override resource
	OTEL_METRIC_EXPORT_INTERVAL                             metrics push period, ms
	OTEL_SDK_DISABLED=true                                  disables export

Without an OTLP endpoint (unit tests, local runs) providers stay no-op and
only structured JSON logs are written to stdout.

Logs: the returned slog.Logger writes JSON lines to stdout and, when export is
enabled, OTLP log records through the otelslog bridge. Both carry trace_id and
span_id of the span found in the logging context, so use the *Context logging
methods (InfoContext, ErrorContext, ...) wherever a request context exists.
*/
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

// ServiceNamespace groups all HaystackAtHome services (resource attribute service.namespace).
const ServiceNamespace = "haystack"

// InstrumentationScope is the scope name of HaystackAtHome own instrumentation.
const InstrumentationScope = "HaystackAtHome"

type Config struct {
	ServiceName    string     // resource service.name, overridden by OTEL_SERVICE_NAME
	ServiceVersion string     // resource service.version
	InstanceID     string     // resource service.instance.id, e.g. config name of the node
	LogLevel       slog.Level // minimal level of emitted logs
	Stdout         io.Writer  // JSON logs destination, os.Stdout if nil
}

type Telemetry struct {
	Logger   *slog.Logger
	Enabled  bool // OTLP export is enabled
	shutdown []func(context.Context) error
}

// Setup creates providers, registers them globally (otel.SetTracerProvider, ...)
// and returns the service logger. Call Shutdown before exit to flush telemetry.
func Setup(ctx context.Context, cfg Config) (*Telemetry, error) {
	if cfg.Stdout == nil {
		cfg.Stdout = os.Stdout
	}
	t := &Telemetry{Enabled: exportEnabled()}

	stdout := slog.NewJSONHandler(cfg.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})
	var handler slog.Handler = &traceContextHandler{next: stdout}

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{}))

	if !t.Enabled {
		t.Logger = slog.New(handler)
		return t, nil
	}

	res, err := newResource(ctx, cfg)
	if err != nil {
		return nil, err
	}

	traceExp, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create OTLP trace exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	t.shutdown = append(t.shutdown, tp.Shutdown)

	metricExp, err := otlpmetricgrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create OTLP metric exporter: %w", err), t.Shutdown(ctx))
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp)),
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(mp)
	t.shutdown = append(t.shutdown, mp.Shutdown)

	// Go runtime metrics (go.memory.*, go.goroutine.count, ...) for the USE view
	if err := runtime.Start(runtime.WithMeterProvider(mp), runtime.WithMinimumReadMemStatsInterval(10*time.Second)); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to start runtime metrics: %w", err), t.Shutdown(ctx))
	}

	logExp, err := otlploggrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create OTLP log exporter: %w", err), t.Shutdown(ctx))
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExp)),
		sdklog.WithResource(res),
	)
	t.shutdown = append(t.shutdown, lp.Shutdown)

	otlpHandler := &levelHandler{
		level: cfg.LogLevel,
		next:  otelslog.NewHandler(InstrumentationScope, otelslog.WithLoggerProvider(lp)),
	}
	t.Logger = slog.New(fanoutHandler{handler, otlpHandler})
	return t, nil
}

// Shutdown flushes and stops all providers.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	var errs []error
	for i := len(t.shutdown) - 1; i >= 0; i-- {
		errs = append(errs, t.shutdown[i](ctx))
	}
	t.shutdown = nil
	return errors.Join(errs...)
}

func exportEnabled() bool {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return false
	}
	for _, v := range []string{
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
	} {
		if os.Getenv(v) != "" {
			return true
		}
	}
	return false
}

func newResource(ctx context.Context, cfg Config) (*resource.Resource, error) {
	attrs := []resource.Option{
		resource.WithAttributes(
			semconv.ServiceName(cfg.ServiceName),
			semconv.ServiceNamespace(ServiceNamespace),
			semconv.ServiceVersion(cfg.ServiceVersion),
		),
		resource.WithHost(),
		resource.WithProcessPID(),
		resource.WithProcessRuntimeName(),
		resource.WithProcessRuntimeVersion(),
		resource.WithTelemetrySDK(),
	}
	if cfg.InstanceID != "" {
		attrs = append(attrs, resource.WithAttributes(semconv.ServiceInstanceID(cfg.InstanceID)))
	}
	// OTEL_SERVICE_NAME / OTEL_RESOURCE_ATTRIBUTES (e.g. deployment.environment.name) win
	attrs = append(attrs, resource.WithFromEnv())
	res, err := resource.New(ctx, attrs...)
	if err != nil && !errors.Is(err, resource.ErrPartialResource) {
		return nil, fmt.Errorf("failed to create telemetry resource: %w", err)
	}
	return res, nil
}
