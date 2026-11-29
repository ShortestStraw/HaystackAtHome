package fatal

import (
	"HaystackAtHome/internal/ss/models"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestReportKeepsFirstError(t *testing.T) {
	r := NewReporter(nil)
	if r.Err() != nil {
		t.Fatalf("Err before report: %v", r.Err())
	}
	first := errors.New("first")
	r.Report(first)
	r.Report(errors.New("second"))
	r.Report(nil)

	select {
	case <-r.Done():
	default:
		t.Fatalf("Done is not closed after Report")
	}
	err := r.Err()
	if !errors.Is(err, &models.ErrFatal{}) || !errors.Is(err, first) {
		t.Fatalf("Err: got %v, want fatal wrapping %v", err, first)
	}
}

func TestNilReporterIsSafe(t *testing.T) {
	var r *Reporter
	r.Report(errors.New("x"))
	if r.Err() != nil {
		t.Fatalf("nil reporter Err: %v", r.Err())
	}
}

func TestRecoverReportsPanic(t *testing.T) {
	r := NewReporter(nil)
	f := func() (err error) {
		defer r.Recover("test", &err)
		panic("boom")
	}
	err := f()
	if !errors.Is(err, &models.ErrFatal{}) || !strings.Contains(err.Error(), "panic in test: boom") {
		t.Fatalf("returned error: %v", err)
	}
	if !errors.Is(r.Err(), &models.ErrFatal{}) {
		t.Fatalf("panic is not reported: %v", r.Err())
	}
}

func TestRecoverWithoutPanic(t *testing.T) {
	r := NewReporter(nil)
	want := errors.New("plain")
	f := func() (err error) {
		defer r.Recover("test", &err)
		return want
	}
	if err := f(); err != want {
		t.Fatalf("returned error: got %v, want %v", err, want)
	}
	if r.Err() != nil {
		t.Fatalf("reported without panic: %v", r.Err())
	}
}

func TestGoReportsPanic(t *testing.T) {
	r := NewReporter(nil)
	r.Go("background", func() { panic("bg boom") })
	select {
	case <-r.Done():
	case <-time.After(5 * time.Second):
		t.Fatalf("panic in goroutine is not reported")
	}
	if !strings.Contains(r.Err().Error(), "panic in background: bg boom") {
		t.Fatalf("Err: %v", r.Err())
	}
}
