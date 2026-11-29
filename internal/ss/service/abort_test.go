package service

import (
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/storage"
	"bytes"
	"context"
	"io"
	"testing"
	"time"
)

func openRealService(t *testing.T, root string, create bool) (*storage.Storage, *Service) {
	t.Helper()
	ctx := t.Context()
	stor, err := storage.Open(ctx, root, storage.WithObjectChecksumming())
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	if create {
		if _, err := stor.AddVolume(ctx, "0", 16*1024*1024); err != nil {
			t.Fatalf("AddVolume: %v", err)
		}
	}
	svc, err := New(ctx, stor,
		WithServiceFeatures(models.ServiceFeatures{Checksum: true}),
		WithMemoryLimit(4096))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := svc.InitObjTable(ctx); err != nil {
		t.Fatalf("InitObjTable: %v", err)
	}
	return stor, svc
}

func stopRealService(t *testing.T, stor *storage.Storage, svc *Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.Stop(ctx); err != nil {
		t.Errorf("Stop: %v", err)
	}
	if err := stor.Close(ctx); err != nil {
		t.Errorf("storage Close: %v", err)
	}
}

func putObj(t *testing.T, svc *Service, key uint64, data []byte) error {
	t.Helper()
	w, err := svc.PutObj(t.Context(), key, uint64(len(data)))
	if err != nil {
		t.Fatalf("PutObj key=%d: %v", key, err)
	}
	if _, err := w.Write(data); err != nil && err != io.EOF {
		t.Fatalf("Write key=%d: %v", key, err)
	}
	return w.Close()
}

func getObj(t *testing.T, svc *Service, key uint64) ([]byte, error) {
	t.Helper()
	rc, _, err := svc.GetObj(t.Context(), key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// Aborted PUT (client disconnected mid-stream) must not become visible, neither
// before nor after restart, and the key must stay reusable.
func TestAbortedPutNotVisibleAfterRestart(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealService(t, root, true)

	w, err := svc.PutObj(t.Context(), 42, 100)
	if err != nil {
		t.Fatalf("PutObj: %v", err)
	}
	if _, err := w.Write([]byte("only-ten!!")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Close(); err == nil {
		t.Fatalf("Close of incomplete object: want error")
	}
	if _, err := getObj(t, svc, 42); err == nil {
		t.Fatalf("aborted object is visible before restart")
	}

	// PutObj closed without a single Write must not touch storage either.
	w, err = svc.PutObj(t.Context(), 43, 100)
	if err != nil {
		t.Fatalf("PutObj 43: %v", err)
	}
	if err := w.Close(); err == nil {
		t.Fatalf("Close of empty object: want error")
	}

	data := bytes.Repeat([]byte{5}, 100)
	if err := putObj(t, svc, 44, data); err != nil {
		t.Fatalf("PutObj 44: %v", err)
	}
	stopRealService(t, stor, svc)

	stor, svc = openRealService(t, root, false)
	defer stopRealService(t, stor, svc)
	if _, err := getObj(t, svc, 42); err == nil {
		t.Fatalf("aborted object is visible after restart")
	}
	if _, err := getObj(t, svc, 43); err == nil {
		t.Fatalf("empty aborted object is visible after restart")
	}
	if got, err := getObj(t, svc, 44); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("object 44 after restart: err=%v equal=%v", err, bytes.Equal(got, data))
	}

	// key of the aborted object is reusable
	data42 := bytes.Repeat([]byte{4}, 100)
	if err := putObj(t, svc, 42, data42); err != nil {
		t.Fatalf("re-put 42: %v", err)
	}
	if got, err := getObj(t, svc, 42); err != nil || !bytes.Equal(got, data42) {
		t.Fatalf("object 42 after re-put: err=%v", err)
	}
}
