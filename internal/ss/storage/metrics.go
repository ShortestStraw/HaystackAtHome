package storage

import (
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/telemetry"
	"context"
	"errors"
	"fmt"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

// Attribute keys of storage metrics, see SEMCONV.md.
const (
	AttrVolumeID    = telemetry.AttrVolumeID
	AttrIOOperation = telemetry.AttrVolumeIOOperation
)

// volume io operations (haystack.volume.io.operation values)
const (
	ioRead   = "read"
	ioWrite  = "write"
	ioDelete = "delete"
	ioSync   = "sync"
)

// ioDurationBuckets are explicit bucket boundaries of haystack.volume.io.duration in seconds:
// from page cache hits (~0.1ms) to slow fsync on loaded disks (seconds).
var ioDurationBuckets = []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// NewStorageMetrics creates storage instruments with @meter, see SEMCONV.md.
func NewStorageMetrics(meter metric.Meter) (*models.StorageMetrics, error) {
	var (
		m    models.StorageMetrics
		err  error
		errs []error
	)
	m.IODuration, err = meter.Float64Histogram("haystack.volume.io.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of volume I/O operations: object read, object write, delete marking and data sync."),
		metric.WithExplicitBucketBoundaries(ioDurationBuckets...))
	errs = append(errs, err)
	m.IO, err = meter.Int64Counter("haystack.volume.io",
		metric.WithUnit("By"),
		metric.WithDescription("Object data bytes read from and written to volumes."))
	errs = append(errs, err)
	m.IOErrors, err = meter.Int64Counter("haystack.volume.io.errors",
		metric.WithUnit("{error}"),
		metric.WithDescription("Failed volume I/O operations."))
	errs = append(errs, err)
	m.AbortedWrites, err = meter.Int64Counter("haystack.object.write.aborted",
		metric.WithUnit("{object}"),
		metric.WithDescription("Object writes that were not completed and discarded from the volume."))
	errs = append(errs, err)
	m.RecoveryDiscarded, err = meter.Int64Counter("haystack.volume.recovery.discarded",
		metric.WithUnit("By"),
		metric.WithDescription("Bytes of unfinished data truncated from volume tails by recovery on open."))
	errs = append(errs, err)
	m.CompactionProgress, err = meter.Float64Gauge("haystack.compaction.progress",
		metric.WithUnit("1"),
		metric.WithDescription("Progress of the running volume compaction copy, from 0 to 1."))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to create storage metrics: %w", err)
	}
	return &m, nil
}

func volAttr(volKey uint64) attribute.KeyValue {
	return AttrVolumeID.String(strconv.FormatUint(volKey, 10))
}

// observer records durations in seconds
type observer interface{ Observe(seconds float64) }

// counter adds byte counts
type counter interface{ Add(n float64) }

type histObserver struct {
	h   metric.Float64Histogram
	set metric.MeasurementOption
}

func (o histObserver) Observe(seconds float64) {
	o.h.Record(context.Background(), seconds, o.set)
}

type intCounter struct {
	c   metric.Int64Counter
	set metric.MeasurementOption
}

func (c intCounter) Add(n float64) {
	c.c.Add(context.Background(), int64(n), c.set)
}

func (stor *Storage) ioObserver(volKey uint64, op string) observer {
	if stor.metrics == nil || stor.metrics.IODuration == nil {
		return nil
	}
	return histObserver{
		h:   stor.metrics.IODuration,
		set: metric.WithAttributeSet(attribute.NewSet(volAttr(volKey), AttrIOOperation.String(op))),
	}
}

func (stor *Storage) ioCounter(volKey uint64, dir attribute.KeyValue) counter {
	if stor.metrics == nil || stor.metrics.IO == nil {
		return nil
	}
	return intCounter{
		c:   stor.metrics.IO,
		set: metric.WithAttributeSet(attribute.NewSet(volAttr(volKey), dir)),
	}
}

func (stor *Storage) metricsWriteLatencyObserver(volKey uint64) observer  { return stor.ioObserver(volKey, ioWrite) }
func (stor *Storage) metricsReadLatencyObserver(volKey uint64) observer   { return stor.ioObserver(volKey, ioRead) }
func (stor *Storage) metricsDeleteLatencyObserver(volKey uint64) observer { return stor.ioObserver(volKey, ioDelete) }
func (stor *Storage) metricsSyncLatencyObserver(volKey uint64) observer   { return stor.ioObserver(volKey, ioSync) }

func (stor *Storage) metricsWriteBytesCounter(volKey uint64) counter {
	return stor.ioCounter(volKey, semconv.DiskIODirectionWrite)
}

func (stor *Storage) metricsReadBytesCounter(volKey uint64) counter {
	return stor.ioCounter(volKey, semconv.DiskIODirectionRead)
}

// errorType is a low cardinality error.type value: the Go type of the innermost
// typed error (e.g. *fs.PathError, *models.ErrObjCSMismatch).
func errorType(err error) string {
	for {
		next := errors.Unwrap(err)
		if next == nil {
			break
		}
		err = next
	}
	return fmt.Sprintf("%T", err)
}

func (stor *Storage) metricsAccountError(volKey uint64, op string, err error) {
	if err == nil || stor.metrics == nil || stor.metrics.IOErrors == nil {
		return
	}
	stor.metrics.IOErrors.Add(context.Background(), 1, metric.WithAttributes(
		volAttr(volKey), AttrIOOperation.String(op), semconv.ErrorTypeKey.String(errorType(err))))
}

func (stor *Storage) metricsAccountWriteError(volKey uint64, err error) {
	stor.metricsAccountError(volKey, ioWrite, err)
}

func (stor *Storage) metricsAccountReadError(volKey uint64, err error) {
	stor.metricsAccountError(volKey, ioRead, err)
}

func (stor *Storage) metricsAccountDeleteError(volKey uint64, err error) {
	stor.metricsAccountError(volKey, ioDelete, err)
}

func (stor *Storage) metricsAccountSyncError(volKey uint64, err error) {
	stor.metricsAccountError(volKey, ioSync, err)
}

func (stor *Storage) metricsAbortedWrite(volKey uint64) {
	if stor.metrics != nil && stor.metrics.AbortedWrites != nil {
		stor.metrics.AbortedWrites.Add(context.Background(), 1, metric.WithAttributes(volAttr(volKey)))
	}
}

func (stor *Storage) metricsRecoveryDiscarded(volKey, bytes uint64) {
	if stor.metrics != nil && stor.metrics.RecoveryDiscarded != nil {
		stor.metrics.RecoveryDiscarded.Add(context.Background(), int64(bytes), metric.WithAttributes(volAttr(volKey)))
	}
}

func (stor *Storage) metricsCompactionProgress(volKey uint64, progress float64) {
	if stor.metrics != nil && stor.metrics.CompactionProgress != nil {
		stor.metrics.CompactionProgress.Record(context.Background(), progress, metric.WithAttributes(volAttr(volKey)))
	}
}

func (stor *Storage) metricsCompactionDone(volKey uint64) {
	stor.metricsCompactionProgress(volKey, 0)
}
