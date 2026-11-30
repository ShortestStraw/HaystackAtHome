package service

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/storage"
	"HaystackAtHome/internal/telemetry"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

type collected map[string][]metricdata.DataPoint[int64]

func collectInt64(t *testing.T, reader *sdkmetric.ManualReader) (collected, map[string]metricdata.Histogram[float64]) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	ints := collected{}
	hists := map[string]metricdata.Histogram[float64]{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				ints[m.Name] = append(ints[m.Name], d.DataPoints...)
			case metricdata.Histogram[float64]:
				hists[m.Name] = d
			}
		}
	}
	return ints, hists
}

func valueOf(points []metricdata.DataPoint[int64], attrs ...attribute.KeyValue) (int64, bool) {
	for _, dp := range points {
		match := true
		for _, kv := range attrs {
			if v, ok := dp.Attributes.Value(kv.Key); !ok || v != kv.Value {
				match = false
				break
			}
		}
		if match {
			return dp.Value, true
		}
	}
	return 0, false
}

func TestServiceMetrics(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	stor, err := storage.Open(ctx, t.TempDir(), storage.WithObjectChecksumming())
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	if _, err := stor.AddVolume(ctx, "0", 16*1024*1024); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	svc, err := New(ctx, stor,
		WithServiceFeatures(models.ServiceFeatures{Checksum: true}),
		WithMemoryLimit(4096),
		WithMeter(mp.Meter("test")))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := svc.InitObjTable(ctx); err != nil {
		t.Fatalf("InitObjTable: %v", err)
	}
	defer stopRealService(t, stor, svc)

	for k := uint64(1); k <= 3; k++ {
		if err := putObj(t, svc, k, bytes.Repeat([]byte{byte(k)}, 1000)); err != nil {
			t.Fatalf("put %d: %v", k, err)
		}
	}
	if err := svc.DelObj(ctx, 2); err != nil {
		t.Fatalf("DelObj: %v", err)
	}

	vol := telemetry.AttrVolumeID.String("0")
	ints, _ := collectInt64(t, reader)
	if v, _ := valueOf(ints["haystack.object.count"], vol, telemetry.AttrObjectState.String("live")); v != 2 {
		t.Errorf("live objects = %d, want 2", v)
	}
	if v, _ := valueOf(ints["haystack.object.count"], vol, telemetry.AttrObjectState.String("deleted")); v != 1 {
		t.Errorf("deleted objects = %d, want 1", v)
	}
	if v, _ := valueOf(ints["haystack.volume.reclaimable"], vol); v != 1000 {
		t.Errorf("reclaimable = %d, want 1000", v)
	}
	used, _ := valueOf(ints["haystack.volume.usage"], vol, telemetry.AttrVolumeState.String("used"))
	free, _ := valueOf(ints["haystack.volume.usage"], vol, telemetry.AttrVolumeState.String("free"))
	if limit, _ := valueOf(ints["haystack.volume.limit"], vol); used <= 0 || used+free != limit || limit != 16*1024*1024 {
		t.Errorf("usage used=%d free=%d limit=%d", used, free, limit)
	}

	if err := svc.CompactVolume(ctx, 0); err != nil {
		t.Fatalf("CompactVolume: %v", err)
	}
	ints, hists := collectInt64(t, reader)
	if v, _ := valueOf(ints["haystack.object.count"], vol, telemetry.AttrObjectState.String("deleted")); v != 0 {
		t.Errorf("deleted objects after compaction = %d, want 0", v)
	}
	if v, _ := valueOf(ints["haystack.compaction.reclaimed"], vol); v <= 1000 {
		t.Errorf("compaction reclaimed = %d, want > 1000 (deleted needle)", v)
	}
	h, ok := hists["haystack.compaction.duration"]
	if !ok || len(h.DataPoints) != 1 || h.DataPoints[0].Count != 1 {
		t.Fatalf("compaction duration: %+v", h)
	}
	if v, _ := h.DataPoints[0].Attributes.Value(telemetry.AttrCompactionOutcome); v.AsString() != "success" {
		t.Errorf("compaction outcome = %q", v.AsString())
	}

	// a rejected call (unknown volume) is not a compaction run
	_ = svc.CompactVolume(ctx, 42)
	_, hists = collectInt64(t, reader)
	if c := hists["haystack.compaction.duration"].DataPoints[0].Count; c != 1 {
		t.Errorf("compaction runs after rejected call = %d, want 1", c)
	}

	// a cancelled run is a failure with a meaningful error.type
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := svc.CompactVolume(cctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("CompactVolume with cancelled ctx: %v, want context.Canceled", err)
	}
	_, hists = collectInt64(t, reader)
	var failed *metricdata.HistogramDataPoint[float64]
	for i := range hists["haystack.compaction.duration"].DataPoints {
		dp := &hists["haystack.compaction.duration"].DataPoints[i]
		if v, _ := dp.Attributes.Value(telemetry.AttrCompactionOutcome); v.AsString() == "failure" {
			failed = dp
		}
	}
	if failed == nil || failed.Count != 1 {
		t.Fatalf("no failed compaction run recorded: %+v", hists["haystack.compaction.duration"].DataPoints)
	}
	if v, _ := failed.Attributes.Value(semconv.ErrorTypeKey); v.AsString() != "context.Canceled" {
		t.Errorf("error.type of cancelled compaction = %q, want context.Canceled", v.AsString())
	}
}
