package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// withTestMeter installs an SDK meter provider with a manual reader for the test.
func withTestMeter(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	prev := otel.GetMeterProvider()
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })
	return reader
}

// sumByAttrs returns the int64 sum of @name for the data point with all @attrs.
func sumByAttrs(t *testing.T, reader *sdkmetric.ManualReader, name string, attrs ...attribute.KeyValue) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range d.DataPoints {
					if hasAll(dp.Attributes, attrs) {
						total += dp.Value
					}
				}
			case metricdata.Histogram[int64]:
				for _, dp := range d.DataPoints {
					if hasAll(dp.Attributes, attrs) {
						total += int64(dp.Count)
					}
				}
			}
		}
	}
	return total
}

func hasAll(set attribute.Set, attrs []attribute.KeyValue) bool {
	for _, kv := range attrs {
		if v, ok := set.Value(kv.Key); !ok || v != kv.Value {
			return false
		}
	}
	return true
}

func TestHandlerRoutesAndBusinessMetrics(t *testing.T) {
	reader := withTestMeter(t)
	srv := setupTestServer(t)
	h := srv.Handler()
	data := []byte("photo bytes")
	key := strconv.Itoa(4242)

	do := func(req *http.Request) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	if w := do(createTestRequest(http.MethodPut, "/"+key, "admin", data)); w.Code != http.StatusOK {
		t.Fatalf("PUT: %d %s", w.Code, w.Body.String())
	}
	if w := do(createTestRequest(http.MethodGet, "/"+key, "admin", nil)); w.Code != http.StatusOK || w.Body.String() != string(data) {
		t.Fatalf("GET: %d %q", w.Code, w.Body.String())
	}
	if w := do(createTestRequest(http.MethodGet, "/", "admin", nil)); w.Code != http.StatusOK {
		t.Fatalf("LIST: %d", w.Code)
	}
	if w := do(createTestRequest(http.MethodDelete, "/"+key, "admin", nil)); w.Code != http.StatusOK {
		t.Fatalf("DELETE: %d", w.Code)
	}
	if w := do(createTestRequest(http.MethodGet, "/"+key, "admin", nil)); w.Code != http.StatusNotFound {
		t.Fatalf("GET deleted: %d", w.Code)
	}
	bad := createTestRequest(http.MethodGet, "/"+key, "admin", nil)
	bad.Header.Set("Signature", "forged")
	if w := do(bad); w.Code != http.StatusUnauthorized {
		t.Fatalf("GET forged: %d", w.Code)
	}

	for _, c := range []struct {
		op, outcome string
		want        int64
	}{
		{OpUpload, OutcomeSuccess, 1},
		{OpDownload, OutcomeSuccess, 1},
		{OpList, OutcomeSuccess, 1},
		{OpDelete, OutcomeSuccess, 1},
		{OpDownload, OutcomeNotFound, 1},
		{OpDownload, OutcomeUnauthorized, 1},
	} {
		got := sumByAttrs(t, reader, "haystack.photo.operations",
			AttrPhotoOperation.String(c.op), AttrPhotoOutcome.String(c.outcome))
		if got != c.want {
			t.Errorf("haystack.photo.operations{%s,%s} = %d, want %d", c.op, c.outcome, got, c.want)
		}
	}
	if got := sumByAttrs(t, reader, "haystack.photo.transferred", AttrPhotoOperation.String(OpUpload)); got != int64(len(data)) {
		t.Errorf("uploaded bytes = %d, want %d", got, len(data))
	}
	if got := sumByAttrs(t, reader, "haystack.photo.size", AttrPhotoOperation.String(OpDownload)); got != 1 {
		t.Errorf("download size observations = %d, want 1", got)
	}
	if got := sumByAttrs(t, reader, "haystack.auth.failures", AttrAuthFailureReason.String(AuthSignatureMismatch)); got != 1 {
		t.Errorf("signature mismatch failures = %d, want 1", got)
	}
}

func TestProbes(t *testing.T) {
	srv := setupTestServer(t)
	h := srv.Handler()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("/healthz: %d", w.Code)
	}

	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("/readyz with reachable storage: %d %s", w.Code, w.Body.String())
	}
	var body struct {
		Status string            `json:"status"`
		Nodes  map[string]string `json:"storage_nodes"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Status != "ready" || body.Nodes["127.0.0.1:9999"] != "ok" {
		t.Fatalf("/readyz body: %s (%v)", w.Body.String(), err)
	}
}

func TestReadyzNotReadyWithoutStorage(t *testing.T) {
	srv := &HaystackServer{} // no hash ring
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz without storage: %d", w.Code)
	}
}
