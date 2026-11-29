package service

import (
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/storage"
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// openRealServiceN is openRealService with @volNum volumes keyed 0..volNum-1.
func openRealServiceN(t *testing.T, root string, volNum int, opts ...Option) (*storage.Storage, *Service) {
	t.Helper()
	ctx := t.Context()
	stor, err := storage.Open(ctx, root, storage.WithObjectChecksumming())
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	for i := 0; i < volNum; i++ {
		if _, err := stor.AddVolume(ctx, strconv.Itoa(i), 16*1024*1024); err != nil {
			t.Fatalf("AddVolume %d: %v", i, err)
		}
	}
	opts = append([]Option{
		WithServiceFeatures(models.ServiceFeatures{Checksum: true}),
		WithMemoryLimit(4096),
	}, opts...)
	svc, err := New(ctx, stor, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := svc.InitObjTable(ctx); err != nil {
		t.Fatalf("InitObjTable: %v", err)
	}
	return stor, svc
}

func testData(key uint64) []byte {
	rng := rand.New(rand.NewSource(int64(key)))
	data := make([]byte, 100+rng.Intn(3000))
	rng.Read(data)
	return data
}

func mustPut(t *testing.T, svc *Service, key uint64) []byte {
	t.Helper()
	data := testData(key)
	if err := putObj(t, svc, key, data); err != nil {
		t.Fatalf("PutObj key=%d: %v", key, err)
	}
	return data
}

func mustDel(t *testing.T, svc *Service, key uint64) {
	t.Helper()
	if err := svc.DelObj(t.Context(), key); err != nil {
		t.Fatalf("DelObj key=%d: %v", key, err)
	}
}

func checkVisible(t *testing.T, svc *Service, live map[uint64][]byte, gone []uint64) {
	t.Helper()
	for key, data := range live {
		got, err := getObj(t, svc, key)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("GetObj key=%d: err=%v equal=%v", key, err, bytes.Equal(got, data))
		}
	}
	for _, key := range gone {
		if _, err := getObj(t, svc, key); !errors.Is(err, &models.ErrNotFound{}) {
			t.Fatalf("GetObj of deleted key=%d: got %v, want ErrNotFound", key, err)
		}
	}
}

func deletedSize(svc *Service, volKey uint64) uint64 {
	svc.objsLock.RLock()
	defer svc.objsLock.RUnlock()
	return svc.objs.DeletedSize(volKey)
}

func volOf(t *testing.T, svc *Service, key uint64) uint64 {
	t.Helper()
	svc.objsLock.RLock()
	defer svc.objsLock.RUnlock()
	ext, err := svc.objs.LookupExt(key)
	if err != nil {
		t.Fatalf("LookupExt key=%d: %v", key, err)
	}
	return ext.VolKey
}

func volFileSize(t *testing.T, root string, volKey uint64) int64 {
	t.Helper()
	st, err := os.Stat(filepath.Join(root, ".volume."+strconv.FormatUint(volKey, 10)))
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	return st.Size()
}

// Compaction reclaims the space of deleted objects: live ones stay readable, deleted
// ones stay gone and their keys are reusable, before and after restart.
func TestCompactVolumeReclaimsDeleted(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealService(t, root, true)

	live := make(map[uint64][]byte)
	for key := uint64(1); key <= 6; key++ {
		live[key] = mustPut(t, svc, key)
	}
	gone := []uint64{2, 5}
	var goneBytes uint64
	for _, key := range gone {
		mustDel(t, svc, key)
		goneBytes += uint64(len(live[key]))
		delete(live, key)
	}
	if got := deletedSize(svc, 0); got != goneBytes {
		t.Fatalf("deletedSize before compaction: got %d, want %d", got, goneBytes)
	}
	before := volFileSize(t, root, 0)

	if err := svc.CompactVolume(t.Context(), 0); err != nil {
		t.Fatalf("CompactVolume: %v", err)
	}
	if after := volFileSize(t, root, 0); after >= before {
		t.Fatalf("volume file did not shrink: %d -> %d", before, after)
	}
	if got := deletedSize(svc, 0); got != 0 {
		t.Fatalf("deletedSize after compaction: got %d, want 0", got)
	}
	checkVisible(t, svc, live, gone)

	// deleted keys are free again, writes land after the compacted tail
	live[2] = mustPut(t, svc, 2)
	live[7] = mustPut(t, svc, 7)
	checkVisible(t, svc, live, []uint64{5})
	stopRealService(t, stor, svc)

	stor, svc = openRealService(t, root, false)
	defer stopRealService(t, stor, svc)
	checkVisible(t, svc, live, []uint64{5})
	if got := deletedSize(svc, 0); got != 0 {
		t.Fatalf("deletedSize after restart: got %d, want 0", got)
	}
	if _, err := svc.PutObj(t.Context(), 7, 10); !errors.Is(err, &models.ErrExists{}) {
		t.Fatalf("re-put of live key after restart: got %v, want ErrExists", err)
	}
}

// Puts issued while a volume is compacted go to other volumes and succeed; when the
// compaction is over the volume takes writes again.
func TestPutDuringCompaction(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealServiceN(t, root, 2)
	defer stopRealService(t, stor, svc)

	live := make(map[uint64][]byte)
	for key := uint64(1); key <= 6; key++ {
		live[key] = mustPut(t, svc, key) // round robin: odd keys in volume 0, even in 1
	}
	mustDel(t, svc, 1)
	mustDel(t, svc, 3)
	delete(live, 1)
	delete(live, 3)

	inCopy := make(chan struct{})
	putsDone := make(chan struct{})
	svc.testBeforeCommit = func() {
		close(inCopy)
		<-putsDone
	}
	compacted := make(chan error, 1)
	go func() { compacted <- svc.CompactVolume(context.Background(), 0) }()
	<-inCopy

	const puts = 8
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for i := 0; i < puts; i++ {
		key := uint64(100 + i)
		data := testData(key)
		mu.Lock()
		live[key] = data
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, err := svc.PutObj(context.Background(), key, uint64(len(data)))
			if err == nil {
				// Write reports io.EOF when the object is complete
				if _, err = w.Write(data); err == nil || errors.Is(err, io.EOF) {
					err = w.Close()
				}
			}
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(putsDone)
	if err := <-compacted; err != nil {
		t.Fatalf("CompactVolume: %v", err)
	}
	if len(errs) != 0 {
		t.Fatalf("puts during compaction failed: %v", errs)
	}
	for i := 0; i < puts; i++ {
		if vol := volOf(t, svc, uint64(100+i)); vol != 1 {
			t.Fatalf("put during compaction of key=%d landed in sealed volume %d", 100+i, vol)
		}
	}
	checkVisible(t, svc, live, []uint64{1, 3})

	// volume 0 is unsealed: the next two round robin puts hit both volumes
	live[200] = mustPut(t, svc, 200)
	live[201] = mustPut(t, svc, 201)
	if volOf(t, svc, 200)+volOf(t, svc, 201) != 1 {
		t.Fatalf("puts after compaction did not use both volumes: %d %d", volOf(t, svc, 200), volOf(t, svc, 201))
	}
	checkVisible(t, svc, live, []uint64{1, 3})
}

// Object deleted after its needle was copied is deleted in the compacted volume too.
func TestDelDuringCompaction(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealService(t, root, true)

	live := make(map[uint64][]byte)
	for key := uint64(1); key <= 4; key++ {
		live[key] = mustPut(t, svc, key)
	}
	mustDel(t, svc, 1)
	delete(live, 1)

	const late = uint64(3)
	svc.testBeforeCommit = func() {
		mustDel(t, svc, late)
		// deletes are visible right away, while the copy already holds the needle
		if _, err := getObj(t, svc, late); !errors.Is(err, &models.ErrNotFound{}) {
			t.Errorf("late deleted object before commit: got %v, want ErrNotFound", err)
		}
	}
	if err := svc.CompactVolume(t.Context(), 0); err != nil {
		t.Fatalf("CompactVolume: %v", err)
	}
	lateSize := uint64(len(live[late]))
	delete(live, late)
	checkVisible(t, svc, live, []uint64{1, late})
	// the compacted file holds the late deleted needle flagged deleted
	if got := deletedSize(svc, 0); got != lateSize {
		t.Fatalf("deletedSize after compaction: got %d, want %d", got, lateSize)
	}
	stopRealService(t, stor, svc)

	stor, svc = openRealService(t, root, false)
	defer stopRealService(t, stor, svc)
	checkVisible(t, svc, live, []uint64{1, late})
	if got := deletedSize(svc, 0); got != lateSize {
		t.Fatalf("deletedSize after restart: got %d, want %d", got, lateSize)
	}
	live[late] = mustPut(t, svc, late)
	checkVisible(t, svc, live, []uint64{1})
}

// One compaction at a time per service; unknown volume is refused.
func TestCompactVolumeExclusive(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealServiceN(t, root, 2)
	defer stopRealService(t, stor, svc)
	mustPut(t, svc, 1)

	inCopy := make(chan struct{})
	release := make(chan struct{})
	svc.testBeforeCommit = func() {
		close(inCopy)
		<-release
	}
	compacted := make(chan error, 1)
	go func() { compacted <- svc.CompactVolume(context.Background(), 0) }()
	<-inCopy

	if err := svc.CompactVolume(t.Context(), 1); !errors.Is(err, &models.ErrExists{}) {
		t.Fatalf("concurrent CompactVolume: got %v, want ErrExists", err)
	}
	close(release)
	if err := <-compacted; err != nil {
		t.Fatalf("CompactVolume: %v", err)
	}
	svc.testBeforeCommit = nil
	if err := svc.CompactVolume(t.Context(), 7); !errors.Is(err, &models.ErrNotFound{}) {
		t.Fatalf("CompactVolume of unknown volume: got %v, want ErrNotFound", err)
	}
	if err := svc.CompactVolume(t.Context(), 1); err != nil {
		t.Fatalf("CompactVolume after the first one: %v", err)
	}
}

// Stop waits for a running compaction.
func TestStopWaitsForCompaction(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealService(t, root, true)
	mustPut(t, svc, 1)

	inCopy := make(chan struct{})
	release := make(chan struct{})
	svc.testBeforeCommit = func() {
		close(inCopy)
		<-release
	}
	compacted := make(chan error, 1)
	go func() { compacted <- svc.CompactVolume(context.Background(), 0) }()
	<-inCopy

	stopped := make(chan struct{})
	go func() {
		_ = svc.Stop(context.Background())
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while compaction is running")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-compacted; err != nil {
		t.Fatalf("CompactVolume: %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after compaction finished")
	}
	stopRealService(t, stor, svc)
}

// Background policy compacts the volume once enough is deleted in it.
func TestBackgroundCompaction(t *testing.T) {
	root := t.TempDir()
	stor, svc := openRealServiceN(t, root, 1, WithCompaction(5*time.Millisecond, 0.3, 1))
	defer stopRealService(t, stor, svc)

	live := make(map[uint64][]byte)
	for key := uint64(1); key <= 4; key++ {
		live[key] = mustPut(t, svc, key)
	}
	mustDel(t, svc, 2) // ~25% deleted: below threshold
	delete(live, 2)
	time.Sleep(30 * time.Millisecond)
	if got := deletedSize(svc, 0); got == 0 {
		t.Fatalf("volume compacted below threshold")
	}
	mustDel(t, svc, 4) // ~50% deleted: compacted at the next tick
	delete(live, 4)
	deadline := time.Now().Add(5 * time.Second)
	for deletedSize(svc, 0) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("volume was not compacted in background")
		}
		time.Sleep(5 * time.Millisecond)
	}
	checkVisible(t, svc, live, []uint64{2, 4})
}

// Invalid policy is rejected on construction.
func TestCompactionPolicyValidation(t *testing.T) {
	cases := []struct {
		name string
		opt  Option
	}{
		{"negative interval", WithCompaction(-time.Second, 0.3, 0)},
		{"threshold above 1", WithCompaction(time.Second, 1.5, 0)},
		{"negative threshold", WithCompaction(time.Second, -0.1, 0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(t.Context(), newMockStorage(),
				WithServiceFeatures(models.ServiceFeatures{Checksum: false}), tc.opt)
			if !errors.Is(err, &models.ErrInvalidParams{}) {
				t.Fatalf("New: got %v, want ErrInvalidParams", err)
			}
		})
	}
}
