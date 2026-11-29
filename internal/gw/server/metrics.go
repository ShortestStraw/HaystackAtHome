package server

import (
	"HaystackAtHome/internal/telemetry"
	"context"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Business metrics of the photo API. Names, units and attributes are the
// HaystackAtHome semantic conventions, see SEMCONV.md.
const meterName = "HaystackAtHome/gw"

const (
	AttrPhotoOperation    = telemetry.AttrPhotoOperation
	AttrPhotoOutcome      = telemetry.AttrPhotoOutcome
	AttrAuthFailureReason = telemetry.AttrAuthFailureReason
)

// haystack.photo.operation values
const (
	OpUpload   = "upload"
	OpDownload = "download"
	OpDelete   = "delete"
	OpList     = "list"
)

// haystack.photo.outcome values
const (
	OutcomeSuccess      = "success"
	OutcomeNotFound     = "not_found"
	OutcomeUnauthorized = "unauthorized"
	OutcomeInvalid      = "invalid"
	OutcomeUnavailable  = "unavailable"
	OutcomeError        = "error"
)

// haystack.auth.failure.reason values
const (
	AuthMissingCredentials = "missing_credentials"
	AuthSignatureMismatch  = "signature_mismatch"
	AuthClockSkew          = "clock_skew"
)

// photo sizes are limited by MaxSize (5 MiB)
var photoSizeBuckets = []float64{1 << 10, 4 << 10, 16 << 10, 64 << 10, 128 << 10, 256 << 10, 512 << 10, 1 << 20, 2 << 20, 3 << 20, 4 << 20, 5 << 20}

type gwMetrics struct {
	operations   metric.Int64Counter
	size         metric.Int64Histogram
	transferred  metric.Int64Counter
	authFailures metric.Int64Counter
}

func newGWMetrics() *gwMetrics {
	meter := otel.Meter(meterName)
	m := &gwMetrics{}
	var err error
	if m.operations, err = meter.Int64Counter("haystack.photo.operations",
		metric.WithUnit("{operation}"),
		metric.WithDescription("Photo API operations by business outcome.")); err != nil {
		slog.Error("failed to create metric", "metric", "haystack.photo.operations", "err", err)
	}
	if m.size, err = meter.Int64Histogram("haystack.photo.size",
		metric.WithUnit("By"),
		metric.WithDescription("Size of successfully uploaded and downloaded photos."),
		metric.WithExplicitBucketBoundaries(photoSizeBuckets...)); err != nil {
		slog.Error("failed to create metric", "metric", "haystack.photo.size", "err", err)
	}
	if m.transferred, err = meter.Int64Counter("haystack.photo.transferred",
		metric.WithUnit("By"),
		metric.WithDescription("Photo payload bytes successfully uploaded and downloaded.")); err != nil {
		slog.Error("failed to create metric", "metric", "haystack.photo.transferred", "err", err)
	}
	if m.authFailures, err = meter.Int64Counter("haystack.auth.failures",
		metric.WithUnit("{failure}"),
		metric.WithDescription("Rejected requests by authentication failure reason.")); err != nil {
		slog.Error("failed to create metric", "metric", "haystack.auth.failures", "err", err)
	}
	return m
}

// outcomeFromStatus maps the HTTP status of a photo API response to haystack.photo.outcome.
func outcomeFromStatus(status int) string {
	switch {
	case status < 300:
		return OutcomeSuccess
	case status == http.StatusNotFound:
		return OutcomeNotFound
	case status == http.StatusUnauthorized || status == http.StatusRequestTimeout:
		return OutcomeUnauthorized
	case status == http.StatusServiceUnavailable:
		return OutcomeUnavailable
	case status < 500:
		return OutcomeInvalid
	default:
		return OutcomeError
	}
}

func (m *gwMetrics) recordOperation(ctx context.Context, op string, status int, payload int64) {
	if m == nil {
		return
	}
	outcome := outcomeFromStatus(status)
	if m.operations != nil {
		m.operations.Add(ctx, 1, metric.WithAttributes(AttrPhotoOperation.String(op), AttrPhotoOutcome.String(outcome)))
	}
	if outcome != OutcomeSuccess || (op != OpUpload && op != OpDownload) {
		return
	}
	opAttr := metric.WithAttributes(AttrPhotoOperation.String(op))
	if m.size != nil {
		m.size.Record(ctx, payload, opAttr)
	}
	if m.transferred != nil {
		m.transferred.Add(ctx, payload, opAttr)
	}
}

func (m *gwMetrics) recordAuthFailure(ctx context.Context, reason string) {
	if m == nil || m.authFailures == nil {
		return
	}
	m.authFailures.Add(ctx, 1, metric.WithAttributes(AttrAuthFailureReason.String(reason)))
}

// statusRecorder captures the response status and body size for business metrics.
type statusRecorder struct {
	http.ResponseWriter
	status  int
	written int64
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	r.written += int64(n)
	return n, err
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
