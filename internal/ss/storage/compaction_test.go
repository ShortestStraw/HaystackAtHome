package storage

import (
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/storage/needle"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func compactFile(root string) string {
	return filepath.Join(root, compactPrefix+"0")
}

func notDeleted(o models.ObjInfo) bool { return !o.Flags.Deleted }

func allStillLive(models.Relocation) bool { return true }

func volGeneration(t *testing.T, stor *Storage) uint32 {
	t.Helper()
	stor.volsMtx.RLock()
	defer stor.volsMtx.RUnlock()
	return stor.vol[0].v.Header().Generation
}

func markDeleted(t *testing.T, stor *Storage, o recObj) {
	t.Helper()
	if err := stor.MarkDeleteObject(t.Context(), 0, o.key, o.off); err != nil {
		t.Fatalf("MarkDeleteObject key=%d: %v", o.key, err)
	}
}

// relocate returns @objs with offsets replaced by their NewOff from @relocs, in relocation order.
func relocate(t *testing.T, objs []recObj, relocs []models.Relocation) []recObj {
	t.Helper()
	byKey := make(map[uint64]recObj, len(objs))
	for _, o := range objs {
		byKey[o.key] = o
	}
	res := make([]recObj, 0, len(relocs))
	for _, r := range relocs {
		o, ok := byKey[r.Key]
		if !ok || o.off != r.OldOff || uint64(len(o.data)) != r.DataSize {
			t.Fatalf("relocation %+v does not match written object %+v", r, o)
		}
		o.off = r.NewOff
		res = append(res, o)
	}
	return res
}

// compactedSize is the expected volume size after compaction keeping @live objects.
func compactedSize(stor *Storage, live []recObj) uint64 {
	size := uint64(stor.vol[0].v.HeaderEnd())
	for _, o := range live {
		size += needle.CalcNeedleSize(uint64(len(o.data)))
	}
	return size
}

func checkReadable(t *testing.T, stor *Storage, objs []recObj) {
	t.Helper()
	for _, o := range objs {
		if got := readObj(t, stor, o.key, o.off); !bytes.Equal(got, o.data) {
			t.Fatalf("key=%d at %d data mismatch", o.key, o.off)
		}
	}
}

// Deleted needles are dropped, live ones are packed from the volume head and readable at
// their new offsets, before and after restart. Generation of the volume file grows.
func TestCompactionDropsDeleted(t *testing.T) {
	cases := []struct {
		name    string
		deleted []int // indexes of deleted objects among 6 written
	}{
		{"none", nil},
		{"first", []int{0}},
		{"middle", []int{2, 3}},
		{"last", []int{5}},
		{"all", []int{0, 1, 2, 3, 4, 5}},
		{"every other", []int{1, 3, 5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			stor := openAbortTestStorage(t, root, true)
			objs := writeRecObjs(t, stor, 1, 2, 3, 4, 5, 6)
			isDeleted := make(map[uint64]bool)
			for _, i := range tc.deleted {
				markDeleted(t, stor, objs[i])
				isDeleted[objs[i].key] = true
			}
			var live []recObj
			for _, o := range objs {
				if !isDeleted[o.key] {
					live = append(live, o)
				}
			}
			oldSize := fileSize(t, volFile(root))

			c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
			if err != nil {
				t.Fatalf("BeginCompaction: %v", err)
			}
			if len(c.Relocations()) != len(live) {
				t.Fatalf("relocations: got %d, want %d", len(c.Relocations()), len(live))
			}
			if got := fileSize(t, volFile(root)); got != oldSize {
				t.Fatalf("source volume changed before commit: %d -> %d", oldSize, got)
			}
			if err := c.Commit(t.Context(), allStillLive); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if err := c.Abort(); err != nil {
				t.Fatalf("Abort after Commit: %v", err)
			}
			moved := relocate(t, live, c.Relocations())

			if _, err := os.Stat(compactFile(root)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("compaction file still exists after commit: %v", err)
			}
			if got, want := fileSize(t, volFile(root)), compactedSize(stor, live); got != want {
				t.Fatalf("volume size after compaction: got %d, want %d", got, want)
			}
			if got := volTail(t, stor); got != compactedSize(stor, live) {
				t.Fatalf("volume tail reported after compaction: got %d, want %d", got, compactedSize(stor, live))
			}
			if gen := volGeneration(t, stor); gen != 1 {
				t.Fatalf("generation after compaction: got %d, want 1", gen)
			}
			checkListed(t, stor, moved, nil)
			checkReadable(t, stor, moved)
			closeAbortTestStorage(t, stor)

			// "crash after rename": the compacted file is what the next open sees
			stor = openAbortTestStorage(t, root, false)
			defer closeAbortTestStorage(t, stor)
			if gen := volGeneration(t, stor); gen != 1 {
				t.Fatalf("generation after reopen: got %d, want 1", gen)
			}
			checkListed(t, stor, moved, nil)
			checkReadable(t, stor, moved)
			for _, i := range tc.deleted {
				if _, err := stor.GetObjectReader(0, objs[i].key, objs[i].off); err == nil {
					t.Fatalf("deleted key=%d is readable at its old offset after compaction", objs[i].key)
				}
			}
		})
	}
}

// Object deleted after it was copied is deleted in the compacted file as well.
func TestCompactionDeleteDuringCopy(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2, 3, 4)
	markDeleted(t, stor, objs[0])

	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	// source stays deletable while the copy exists
	late := objs[2]
	markDeleted(t, stor, late)
	if _, err := stor.GetObjectReader(0, late.key, late.off); err == nil {
		t.Fatalf("late deleted object readable from the source")
	}

	err = c.Commit(t.Context(), func(r models.Relocation) bool { return r.Key != late.key })
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	moved := relocate(t, objs[1:], c.Relocations())

	check := func(stor *Storage) {
		t.Helper()
		listed, err := stor.ListObjects(t.Context(), 0)
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		if len(listed) != 3 {
			t.Fatalf("listed %d objects, want 3: %+v", len(listed), listed)
		}
		for i, o := range listed {
			if o.Key != moved[i].key || o.Offset != moved[i].off {
				t.Fatalf("listed[%d] = %+v, want key=%d off=%d", i, o, moved[i].key, moved[i].off)
			}
			if o.Flags.Deleted != (o.Key == late.key) {
				t.Fatalf("listed[%d] = %+v: deleted flag, want %v", i, o, o.Key == late.key)
			}
		}
		if _, err := stor.GetObjectReader(0, late.key, moved[1].off); !errors.Is(err, &models.ErrNotFound{}) {
			t.Fatalf("GetObjectReader of late deleted object: got %v, want ErrNotFound", err)
		}
		checkReadable(t, stor, []recObj{moved[0], moved[2]})
	}
	check(stor)
	closeAbortTestStorage(t, stor)

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	check(stor)
}

// Reader opened before the commit keeps reading the old file, readers opened after it
// use the new offsets.
func TestCompactionReaderSpansCommit(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	defer closeAbortTestStorage(t, stor)
	objs := writeRecObjs(t, stor, 1, 2, 3)
	markDeleted(t, stor, objs[0])

	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	old := objs[2]
	rd, err := stor.GetObjectReader(0, old.key, old.off)
	if err != nil {
		t.Fatalf("GetObjectReader before commit: %v", err)
	}
	head := make([]byte, 10)
	if _, err := io.ReadFull(rd, head); err != nil {
		t.Fatalf("ReadFull before commit: %v", err)
	}

	if err := c.Commit(t.Context(), allStillLive); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	moved := relocate(t, objs[1:], c.Relocations())

	rest, err := io.ReadAll(rd)
	if err != nil {
		t.Fatalf("ReadAll after commit: %v", err)
	}
	if err := rd.Close(); err != nil {
		t.Fatalf("Close reader spanning commit: %v", err)
	}
	if got := append(head, rest...); !bytes.Equal(got, old.data) {
		t.Fatalf("reader spanning commit: data mismatch")
	}

	// old offsets are gone, new ones work
	if _, err := stor.GetObjectReader(0, old.key, old.off); err == nil {
		t.Fatalf("old offset of key=%d still resolves after commit", old.key)
	}
	checkReadable(t, stor, moved)
}

// Aborted compaction leaves no trace: temp file removed, source unchanged and writable.
func TestCompactionAbort(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	defer closeAbortTestStorage(t, stor)
	objs := writeRecObjs(t, stor, 1, 2, 3)
	markDeleted(t, stor, objs[1])
	size := fileSize(t, volFile(root))

	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	if _, err := os.Stat(compactFile(root)); err != nil {
		t.Fatalf("compaction file must exist before abort: %v", err)
	}
	if err := c.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if err := c.Abort(); err != nil {
		t.Fatalf("second Abort: %v", err)
	}
	if err := c.Commit(t.Context(), allStillLive); err == nil {
		t.Fatalf("Commit after Abort must fail")
	}

	if _, err := os.Stat(compactFile(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compaction file after abort: %v", err)
	}
	if got := fileSize(t, volFile(root)); got != size {
		t.Fatalf("source size after abort: got %d, want %d", got, size)
	}
	if gen := volGeneration(t, stor); gen != 0 {
		t.Fatalf("generation after abort: got %d, want 0", gen)
	}
	listed, err := stor.ListObjects(t.Context(), 0)
	if err != nil || len(listed) != 3 || !listed[1].Flags.Deleted {
		t.Fatalf("source listing after abort: %+v %v", listed, err)
	}
	checkReadable(t, stor, []recObj{objs[0], objs[2]})

	next := writeRecObjs(t, stor, 4)
	if next[0].off != size {
		t.Fatalf("offset of write after abort: got %d, want %d", next[0].off, size)
	}
	// and the volume can be compacted again
	c, err = stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction after abort: %v", err)
	}
	if err := c.Commit(t.Context(), allStillLive); err != nil {
		t.Fatalf("Commit after abort: %v", err)
	}
	checkReadable(t, stor, relocate(t, []recObj{objs[0], objs[2], next[0]}, c.Relocations()))
}

// Crash before the rename leaves .compact.<key> behind: it is removed on open and the
// old volume is intact.
func TestCompactionLeftoverRemovedOnOpen(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2, 3)
	markDeleted(t, stor, objs[1])
	size := fileSize(t, volFile(root))

	if _, err := stor.BeginCompaction(t.Context(), 0, notDeleted); err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	// "crash": storage is closed with the compaction neither committed nor aborted
	closeAbortTestStorage(t, stor)
	if _, err := os.Stat(compactFile(root)); err != nil {
		t.Fatalf("compaction file must survive the crash: %v", err)
	}

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	if _, err := os.Stat(compactFile(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compaction leftover after open: %v", err)
	}
	if got := fileSize(t, volFile(root)); got != size {
		t.Fatalf("volume size after open: got %d, want %d", got, size)
	}
	if gen := volGeneration(t, stor); gen != 0 {
		t.Fatalf("generation after open: got %d, want 0", gen)
	}
	listed, err := stor.ListObjects(t.Context(), 0)
	if err != nil || len(listed) != 3 || !listed[1].Flags.Deleted {
		t.Fatalf("listing after open: %+v %v", listed, err)
	}
	checkReadable(t, stor, []recObj{objs[0], objs[2]})
}

// Writes after the commit append right after the compacted tail, with correct offsets,
// and survive restart together with the relocated objects.
func TestCompactionWritesAfterCommit(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2, 3)
	markDeleted(t, stor, objs[0])

	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	if err := c.Commit(t.Context(), allStillLive); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	moved := relocate(t, objs[1:], c.Relocations())
	tail := compactedSize(stor, moved)

	next := writeRecObjs(t, stor, 4, 5)
	if next[0].off != tail {
		t.Fatalf("first write after compaction at %d, want %d", next[0].off, tail)
	}
	if next[1].off != needleEnd(next[0]) {
		t.Fatalf("second write after compaction at %d, want %d", next[1].off, needleEnd(next[0]))
	}
	all := append(moved, next...)
	checkListed(t, stor, all, nil)
	checkReadable(t, stor, all)
	closeAbortTestStorage(t, stor)

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	checkListed(t, stor, all, nil)
	checkReadable(t, stor, all)
}

// Live needle with corrupted data is copied as is: it stays readable (with checksum
// error on close) and listed as CsMismatched.
func TestCompactionKeepsCsMismatched(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2, 3)
	markDeleted(t, stor, objs[0])
	closeAbortTestStorage(t, stor)

	bad := objs[1]
	modifyFile(t, volFile(root), func(fd *os.File) {
		if _, err := fd.WriteAt([]byte{^bad.data[7]}, int64(bad.off+needle.DataShift+7)); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
	})

	stor = openAbortTestStorage(t, root, false)
	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	if err := c.Commit(t.Context(), allStillLive); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	moved := relocate(t, objs[1:], c.Relocations())
	closeAbortTestStorage(t, stor)

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	checkListed(t, stor, moved, map[uint64]bool{bad.key: true})
	rd, err := stor.GetObjectReader(0, bad.key, moved[0].off)
	if err != nil {
		t.Fatalf("GetObjectReader of cs mismatched: %v", err)
	}
	got, err := io.ReadAll(rd)
	if err != nil || len(got) != len(bad.data) {
		t.Fatalf("ReadAll of cs mismatched: %d bytes, %v", len(got), err)
	}
	if err := rd.Close(); !errors.Is(err, &models.ErrObjCSMismatch{}) {
		t.Fatalf("Close of cs mismatched reader: got %v, want ErrObjCSMismatch", err)
	}
	checkReadable(t, stor, moved[1:])
}

// Second compaction of the same volume is refused while the first one is in progress,
// but a different volume can be compacted. After Abort the volume is free again.
func TestCompactionOnePerVolume(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	defer closeAbortTestStorage(t, stor)
	if _, err := stor.AddVolume(t.Context(), "1", abortTestVolSz); err != nil {
		t.Fatalf("AddVolume 1: %v", err)
	}
	writeRecObjs(t, stor, 1, 2)

	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction: %v", err)
	}
	if _, err := stor.BeginCompaction(t.Context(), 0, notDeleted); !errors.Is(err, &models.ErrExists{}) {
		t.Fatalf("second BeginCompaction: got %v, want ErrExists", err)
	}
	other, err := stor.BeginCompaction(t.Context(), 1, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction of other volume: %v", err)
	}
	if err := other.Abort(); err != nil {
		t.Fatalf("Abort other: %v", err)
	}
	if err := c.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	c, err = stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction after abort: %v", err)
	}
	if err := c.Commit(t.Context(), allStillLive); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := stor.BeginCompaction(t.Context(), 7, notDeleted); !errors.Is(err, &models.ErrNotFound{}) {
		t.Fatalf("BeginCompaction of unknown volume: got %v, want ErrNotFound", err)
	}
}

// Cancelled context aborts the copy cleanly.
func TestCompactionCancelled(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	defer closeAbortTestStorage(t, stor)
	objs := writeRecObjs(t, stor, 1, 2, 3)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := stor.BeginCompaction(ctx, 0, notDeleted); !errors.Is(err, context.Canceled) {
		t.Fatalf("BeginCompaction with cancelled ctx: got %v, want context.Canceled", err)
	}
	if _, err := os.Stat(compactFile(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compaction file after cancelled compaction: %v", err)
	}
	checkListed(t, stor, objs, nil)
	c, err := stor.BeginCompaction(t.Context(), 0, notDeleted)
	if err != nil {
		t.Fatalf("BeginCompaction after cancelled one: %v", err)
	}
	if err := c.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
}
