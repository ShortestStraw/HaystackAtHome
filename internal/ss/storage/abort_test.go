package storage

import (
	"HaystackAtHome/internal/ss/models"
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"sync"
	"testing"
	"time"
)

const abortTestVolSz = 64 * 1024 * 1024

func openAbortTestStorage(t *testing.T, root string, create bool) *Storage {
	t.Helper()
	stor, err := Open(t.Context(), root, WithObjectChecksumming())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if create {
		if _, err := stor.AddVolume(t.Context(), "0", abortTestVolSz); err != nil {
			t.Fatalf("AddVolume: %v", err)
		}
	}
	return stor
}

func closeAbortTestStorage(t *testing.T, stor *Storage) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := stor.Close(ctx); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func volTail(t *testing.T, stor *Storage) uint64 {
	t.Helper()
	vols, err := stor.ListVolumes(t.Context())
	if err != nil || len(vols) != 1 {
		t.Fatalf("ListVolumes: %v %v", vols, err)
	}
	return vols[0].Space.Used
}

// writeAll writes data to wr and closes it, returning Close error.
func writeAll(t *testing.T, wr models.ObjectWriter, data []byte) error {
	t.Helper()
	if _, err := wr.Write(data); err != nil && err != io.EOF {
		t.Fatalf("Write: %v", err)
	}
	return wr.Close()
}

func readObj(t *testing.T, stor *Storage, objKey, off uint64) []byte {
	t.Helper()
	rd, err := stor.GetObjectReader(0, objKey, off)
	if err != nil {
		t.Fatalf("GetObjectReader key=%d off=%d: %v", objKey, off, err)
	}
	defer rd.Close()
	got, err := io.ReadAll(rd)
	if err != nil {
		t.Fatalf("ReadAll key=%d: %v", objKey, err)
	}
	return got
}

// Partially written object is truncated from the volume: the next object takes
// its place and after reopen the aborted object is not found by the volume scan.
func TestAbortedWriteIsDiscarded(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	tail := volTail(t, stor)

	wr1, err := stor.PutObjectWriter(0, 1, 100)
	if err != nil {
		t.Fatalf("PutObjectWriter 1: %v", err)
	}
	if _, err := wr1.Write([]byte("only-ten!!")); err != nil {
		t.Fatalf("Write 1: %v", err)
	}
	if err := wr1.Close(); !errors.Is(err, &models.ErrObjValidation{}) {
		t.Fatalf("Close of incomplete object: got %v, want ErrObjValidation", err)
	}
	if got := volTail(t, stor); got != tail {
		t.Fatalf("volume tail after abort: got %d, want %d", got, tail)
	}

	data2 := bytes.Repeat([]byte{2}, 300)
	wr2, err := stor.PutObjectWriter(0, 2, uint64(len(data2)))
	if err != nil {
		t.Fatalf("PutObjectWriter 2: %v", err)
	}
	if err := writeAll(t, wr2, data2); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if wr2.Offset() != tail {
		t.Fatalf("object 2 offset: got %d, want %d (place of the aborted object)", wr2.Offset(), tail)
	}
	if got := readObj(t, stor, 2, wr2.Offset()); !bytes.Equal(got, data2) {
		t.Fatalf("object 2 data mismatch")
	}
	closeAbortTestStorage(t, stor)

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	objs, err := stor.ListObjects(t.Context(), 0)
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	if len(objs) != 1 || objs[0].Key != 2 || objs[0].Offset != tail || objs[0].Flags.CsMismatched {
		t.Fatalf("objects after reopen: got %+v, want only key 2 at %d", objs, tail)
	}
}

// Writer closed without writing anything never shifts offsets of the writers enqueued after it.
func TestAbortBeforeTurnKeepsOffsets(t *testing.T) {
	stor := openAbortTestStorage(t, t.TempDir(), true)
	defer closeAbortTestStorage(t, stor)
	tail := volTail(t, stor)

	wr1, err := stor.PutObjectWriter(0, 1, 100) // gets the turn immediately
	if err != nil {
		t.Fatalf("PutObjectWriter 1: %v", err)
	}
	wr2, err := stor.PutObjectWriter(0, 2, 100) // waits for the turn
	if err != nil {
		t.Fatalf("PutObjectWriter 2: %v", err)
	}
	if err := wr1.Close(); !errors.Is(err, &models.ErrObjValidation{}) {
		t.Fatalf("Close 1: got %v, want ErrObjValidation", err)
	}

	data2 := bytes.Repeat([]byte{7}, 100)
	if err := writeAll(t, wr2, data2); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if wr2.Offset() != tail {
		t.Fatalf("object 2 offset: got %d, want %d", wr2.Offset(), tail)
	}
	if got := readObj(t, stor, 2, wr2.Offset()); !bytes.Equal(got, data2) {
		t.Fatalf("object 2 data mismatch")
	}
}

// Writer that leaves the queue while waiting does not break the turn order:
// the current holder and the writers after it keep working.
func TestAbortWhileWaitingForTurn(t *testing.T) {
	stor := openAbortTestStorage(t, t.TempDir(), true)
	defer closeAbortTestStorage(t, stor)

	data1 := bytes.Repeat([]byte{1}, 200)
	wr1, err := stor.PutObjectWriter(0, 1, uint64(len(data1)))
	if err != nil {
		t.Fatalf("PutObjectWriter 1: %v", err)
	}
	if _, err := wr1.Write(data1[:50]); err != nil { // holds the turn
		t.Fatalf("Write 1: %v", err)
	}

	wr2, err := stor.PutObjectWriter(0, 2, 100)
	if err != nil {
		t.Fatalf("PutObjectWriter 2: %v", err)
	}
	data3 := bytes.Repeat([]byte{3}, 100)
	wr3, err := stor.PutObjectWriter(0, 3, uint64(len(data3)))
	if err != nil {
		t.Fatalf("PutObjectWriter 3: %v", err)
	}
	if err := wr2.Close(); !errors.Is(err, &models.ErrObjValidation{}) { // leaves the queue
		t.Fatalf("Close 2: got %v, want ErrObjValidation", err)
	}

	done3 := make(chan error, 1)
	go func() { done3 <- writeAll(t, wr3, data3) }()

	if _, err := wr1.Write(data1[50:]); err != nil && err != io.EOF {
		t.Fatalf("Write 1: %v", err)
	}
	if err := wr1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := <-done3; err != nil {
		t.Fatalf("Close 3: %v", err)
	}

	if got := readObj(t, stor, 1, wr1.Offset()); !bytes.Equal(got, data1) {
		t.Fatalf("object 1 data mismatch")
	}
	if got := readObj(t, stor, 3, wr3.Offset()); !bytes.Equal(got, data3) {
		t.Fatalf("object 3 data mismatch")
	}
	if want := wr1.Offset() + uint64(len(data1)); wr3.Offset() <= want {
		t.Fatalf("object 3 offset %d overlaps object 1 [%d, %d)", wr3.Offset(), wr1.Offset(), want)
	}
}

// Many concurrent writers, some of which abort at random points. Every completed
// object must be readable at its offset, and the volume scan after reopen must
// return exactly the completed objects.
func TestConcurrentWritesWithAborts(t *testing.T) {
	const (
		writers = 16
		perW    = 25
	)
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)

	type result struct {
		key  uint64
		off  uint64
		data []byte
	}
	var (
		mu   sync.Mutex
		done []result
		wg   sync.WaitGroup
	)
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g)))
			for i := 0; i < perW; i++ {
				key := uint64(g*perW + i + 1)
				data := make([]byte, 1+rng.Intn(64*1024))
				rng.Read(data)
				wr, err := stor.PutObjectWriter(0, key, uint64(len(data)))
				if err != nil {
					t.Errorf("PutObjectWriter key=%d: %v", key, err)
					return
				}
				abortAt := -1
				if rng.Intn(3) == 0 {
					abortAt = rng.Intn(len(data))
				}
				const chunk = 4096
				for off := 0; off < len(data); off += chunk {
					end := min(off+chunk, len(data))
					if abortAt >= 0 && end > abortAt {
						end = abortAt
					}
					if end > off {
						if _, err := wr.Write(data[off:end]); err != nil && err != io.EOF {
							t.Errorf("Write key=%d: %v", key, err)
							return
						}
					}
					if abortAt >= 0 && end == abortAt {
						break
					}
				}
				err = wr.Close()
				if abortAt >= 0 {
					if !errors.Is(err, &models.ErrObjValidation{}) {
						t.Errorf("Close of aborted key=%d: got %v, want ErrObjValidation", key, err)
					}
					continue
				}
				if err != nil {
					t.Errorf("Close key=%d: %v", key, err)
					continue
				}
				mu.Lock()
				done = append(done, result{key, wr.Offset(), data})
				mu.Unlock()
			}
		}(g)
	}
	wg.Wait()

	for _, r := range done {
		if got := readObj(t, stor, r.key, r.off); !bytes.Equal(got, r.data) {
			t.Fatalf("key=%d: data mismatch", r.key)
		}
	}
	closeAbortTestStorage(t, stor)

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	objs, err := stor.ListObjects(t.Context(), 0)
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	want := make(map[uint64]uint64, len(done))
	for _, r := range done {
		want[r.key] = r.off
	}
	if len(objs) != len(want) {
		t.Fatalf("objects after reopen: got %d, want %d", len(objs), len(want))
	}
	for _, o := range objs {
		if off, ok := want[o.Key]; !ok || off != o.Offset || o.Flags.CsMismatched {
			t.Fatalf("unexpected object after reopen: %+v (want off %d, known %v)", o, off, ok)
		}
	}
	t.Logf("completed %d objects, aborted %d", len(done), writers*perW-len(done))
}
