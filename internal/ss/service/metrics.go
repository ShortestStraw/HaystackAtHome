package service

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"HaystackAtHome/internal/telemetry"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

// Service metrics, see SEMCONV.md: object index and volume space state of the
// storage node (observed on collection) and compaction runs.
const meterName = "HaystackAtHome/ss"

var compactionDurationBuckets = []float64{0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300, 900, 3600}

type serviceMetrics struct {
	objects     metric.Int64ObservableUpDownCounter
	usage       metric.Int64ObservableUpDownCounter
	limit       metric.Int64ObservableUpDownCounter
	reclaimable metric.Int64ObservableUpDownCounter

	compactionDuration  metric.Float64Histogram
	compactionReclaimed metric.Int64Counter

	reg metric.Registration
}

// WithMeter sets the meter of service metrics, the global meter provider is used by default.
func WithMeter(meter metric.Meter) Option {
	return func(s *Service) {
		s.meter = meter
	}
}

func (s *Service) initMetrics() error {
	meter := s.meter
	if meter == nil {
		meter = otel.Meter(meterName)
	}
	m := &serviceMetrics{}
	var err error
	var errs []error
	m.objects, err = meter.Int64ObservableUpDownCounter("haystack.object.count",
		metric.WithUnit("{object}"),
		metric.WithDescription("Objects in the index of the storage node by volume and state."))
	errs = append(errs, err)
	m.usage, err = meter.Int64ObservableUpDownCounter("haystack.volume.usage",
		metric.WithUnit("By"),
		metric.WithDescription("Volume space by state: used (written) and free (available for new objects)."))
	errs = append(errs, err)
	m.limit, err = meter.Int64ObservableUpDownCounter("haystack.volume.limit",
		metric.WithUnit("By"),
		metric.WithDescription("Maximum size of a volume."))
	errs = append(errs, err)
	m.reclaimable, err = meter.Int64ObservableUpDownCounter("haystack.volume.reclaimable",
		metric.WithUnit("By"),
		metric.WithDescription("Data bytes of deleted objects that compaction can reclaim."))
	errs = append(errs, err)
	m.compactionDuration, err = meter.Float64Histogram("haystack.compaction.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of volume compaction runs."),
		metric.WithExplicitBucketBoundaries(compactionDurationBuckets...))
	errs = append(errs, err)
	m.compactionReclaimed, err = meter.Int64Counter("haystack.compaction.reclaimed",
		metric.WithUnit("By"),
		metric.WithDescription("Volume bytes freed by successful compactions."))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("failed to create service metrics: %w", err)
	}

	m.reg, err = meter.RegisterCallback(s.observe, m.objects, m.usage, m.limit, m.reclaimable)
	if err != nil {
		return fmt.Errorf("failed to register service metrics callback: %w", err)
	}
	s.metrics = m
	return nil
}

func volAttr(volKey uint64) attribute.KeyValue {
	return telemetry.AttrVolumeID.String(strconv.FormatUint(volKey, 10))
}

// observe reports index and space state on metrics collection.
func (s *Service) observe(ctx context.Context, o metric.Observer) error {
	m := s.metrics
	vols, err := s.stor.ListVolumes(ctx)
	if err != nil {
		return err
	}
	for _, v := range vols {
		vol := volAttr(v.Key)
		o.ObserveInt64(m.usage, int64(v.Space.Used), metric.WithAttributes(vol, telemetry.AttrVolumeState.String("used")))
		o.ObserveInt64(m.usage, int64(v.Space.Free), metric.WithAttributes(vol, telemetry.AttrVolumeState.String("free")))
		o.ObserveInt64(m.limit, int64(v.Space.Used+v.Space.Free), metric.WithAttributes(vol))
	}

	s.objsLock.RLock()
	defer s.objsLock.RUnlock()
	for _, key := range s.objs.VolumeKeys() {
		vol := volAttr(key)
		live, deleted := s.objs.Counts(key)
		o.ObserveInt64(m.objects, int64(live), metric.WithAttributes(vol, telemetry.AttrObjectState.String("live")))
		o.ObserveInt64(m.objects, int64(deleted), metric.WithAttributes(vol, telemetry.AttrObjectState.String("deleted")))
		o.ObserveInt64(m.reclaimable, int64(s.objs.DeletedSize(key)), metric.WithAttributes(vol))
	}
	return nil
}

// recordCompaction records a finished compaction run of @volKey.
func (s *Service) recordCompaction(ctx context.Context, volKey uint64, start time.Time, reclaimed uint64, err error) {
	if s.metrics == nil {
		return
	}
	attrs := []attribute.KeyValue{volAttr(volKey), telemetry.AttrCompactionOutcome.String("success")}
	if err != nil {
		attrs[1] = telemetry.AttrCompactionOutcome.String("failure")
		attrs = append(attrs, semconv.ErrorTypeKey.String(fmt.Sprintf("%T", errors.Unwrap(err))))
	}
	s.metrics.compactionDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
	if err == nil && reclaimed > 0 {
		s.metrics.compactionReclaimed.Add(ctx, int64(reclaimed), metric.WithAttributes(volAttr(volKey)))
	}
}

func (s *Service) stopMetrics() {
	if s.metrics != nil && s.metrics.reg != nil {
		_ = s.metrics.reg.Unregister()
	}
}
