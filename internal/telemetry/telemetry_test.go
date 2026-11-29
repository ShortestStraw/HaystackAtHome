package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestLogsCarryTraceContext(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	var out bytes.Buffer
	tel, err := Setup(context.Background(), Config{ServiceName: "test", LogLevel: slog.LevelInfo, Stdout: &out})
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if tel.Enabled {
		t.Fatalf("export must be disabled without OTLP endpoint")
	}

	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("test").Start(context.Background(), "op")
	tel.Logger.InfoContext(ctx, "inside span", "key", 1)
	span.End()
	tel.Logger.Info("outside span")
	tel.Logger.Debug("filtered by level")

	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
	if len(lines) != 2 {
		t.Fatalf("got %d log lines, want 2:\n%s", len(lines), out.String())
	}
	var in, outside map[string]any
	if err := json.Unmarshal(lines[0], &in); err != nil {
		t.Fatalf("log line is not JSON: %v", err)
	}
	if err := json.Unmarshal(lines[1], &outside); err != nil {
		t.Fatalf("log line is not JSON: %v", err)
	}
	sc := span.SpanContext()
	if in["trace_id"] != sc.TraceID().String() || in["span_id"] != sc.SpanID().String() {
		t.Errorf("trace context not in log: %v", in)
	}
	if _, ok := outside["trace_id"]; ok {
		t.Errorf("trace_id outside span: %v", outside)
	}
}

func TestExportEnabledByEnv(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4317")
	t.Setenv("OTEL_SDK_DISABLED", "")
	if !exportEnabled() {
		t.Errorf("export must be enabled with OTLP endpoint")
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	if exportEnabled() {
		t.Errorf("OTEL_SDK_DISABLED=true must disable export")
	}
}
