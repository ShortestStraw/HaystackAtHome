package storage

import (
	"HaystackAtHome/internal/ss/storage/needle"
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

type recObj struct {
	key  uint64
	off  uint64
	data []byte
}

// writeRecObjs writes objects with given keys into volume 0 and returns them with offsets.
func writeRecObjs(t *testing.T, stor *Storage, keys ...uint64) []recObj {
	t.Helper()
	rng := rand.New(rand.NewSource(int64(keys[0])))
	res := make([]recObj, 0, len(keys))
	for _, k := range keys {
		data := make([]byte, 100+rng.Intn(5000))
		rng.Read(data)
		wr, err := stor.PutObjectWriter(0, k, uint64(len(data)))
		if err != nil {
			t.Fatalf("PutObjectWriter key=%d: %v", k, err)
		}
		if err := writeAll(t, wr, data); err != nil {
			t.Fatalf("Close key=%d: %v", k, err)
		}
		res = append(res, recObj{k, wr.Offset(), data})
	}
	return res
}

func needleEnd(o recObj) uint64 {
	return o.off + needle.CalcNeedleSize(uint64(len(o.data)))
}

func volFile(root string) string {
	return filepath.Join(root, volPrefix+"0")
}

func fileSize(t *testing.T, path string) uint64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	return uint64(st.Size())
}

func modifyFile(t *testing.T, path string, f func(*os.File)) {
	t.Helper()
	fd, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	f(fd)
	if err := fd.Close(); err != nil {
		t.Fatalf("Close file: %v", err)
	}
}

// checkListed checks that volume 0 lists exactly @want (ignoring order of nothing: scan order is offset order).
func checkListed(t *testing.T, stor *Storage, want []recObj, csMismatched map[uint64]bool) {
	t.Helper()
	objs, err := stor.ListObjects(t.Context(), 0)
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	if len(objs) != len(want) {
		t.Fatalf("listed %d objects %+v, want %d", len(objs), objs, len(want))
	}
	for i, o := range objs {
		w := want[i]
		if o.Key != w.key || o.Offset != w.off || o.DataSize != uint64(len(w.data)) || o.Flags.CsMismatched != csMismatched[w.key] {
			t.Fatalf("listed[%d] = %+v, want key=%d off=%d size=%d csMismatched=%v", i, o, w.key, w.off, len(w.data), csMismatched[w.key])
		}
	}
}

// Crash in the middle of a needle write leaves a torn tail: it is truncated on open,
// existing objects survive and new objects are appended right after them.
func TestRecoverTornTail(t *testing.T) {
	cases := []struct {
		name string
		cut  func(o recObj) uint64 // how much of the last needle survives the crash
	}{
		{"header part", func(o recObj) uint64 { return 20 }},
		{"header and part of data", func(o recObj) uint64 { return needle.DataShift + 10 }},
		{"all but footer tail", func(o recObj) uint64 { return needle.CalcNeedleSize(uint64(len(o.data))) - 3 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			stor := openAbortTestStorage(t, root, true)
			objs := writeRecObjs(t, stor, 1, 2, 3)
			closeAbortTestStorage(t, stor)

			torn := objs[2]
			if err := os.Truncate(volFile(root), int64(torn.off+tc.cut(torn))); err != nil {
				t.Fatalf("Truncate: %v", err)
			}

			stor = openAbortTestStorage(t, root, false)
			if got := fileSize(t, volFile(root)); got != torn.off {
				t.Fatalf("volume size after recovery: got %d, want %d", got, torn.off)
			}
			checkListed(t, stor, objs[:2], nil)

			next := writeRecObjs(t, stor, 4)
			if next[0].off != torn.off {
				t.Fatalf("new object offset: got %d, want %d", next[0].off, torn.off)
			}
			closeAbortTestStorage(t, stor)

			stor = openAbortTestStorage(t, root, false)
			defer closeAbortTestStorage(t, stor)
			checkListed(t, stor, append(objs[:2:2], next...), nil)
			for _, o := range append(objs[:2:2], next...) {
				if got := readObj(t, stor, o.key, o.off); !bytes.Equal(got, o.data) {
					t.Fatalf("key=%d data mismatch", o.key)
				}
			}
		})
	}
}

// Garbage after the last needle is truncated.
func TestRecoverGarbageTail(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2)
	closeAbortTestStorage(t, stor)

	end := needleEnd(objs[1])
	garbage := make([]byte, 3000)
	rand.New(rand.NewSource(1)).Read(garbage)
	modifyFile(t, volFile(root), func(fd *os.File) {
		if _, err := fd.WriteAt(garbage, int64(end)); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
	})

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	if got := fileSize(t, volFile(root)); got != end {
		t.Fatalf("volume size after recovery: got %d, want %d", got, end)
	}
	checkListed(t, stor, objs, nil)
}

// Damage in the middle of the volume is skipped, not truncated: needles after it stay
// available and the volume tail is untouched.
func TestMidVolumeDamageIsSkipped(t *testing.T) {
	cases := []struct {
		name   string
		damage func(o recObj) (off uint64, b []byte)
	}{
		{"header magic", func(o recObj) (uint64, []byte) { return o.off, []byte("garbage!") }},
		{"footer magic", func(o recObj) (uint64, []byte) {
			return o.off + needle.DataShift + uint64(len(o.data)), []byte("garbage!")
		}},
		{"data size", func(o recObj) (uint64, []byte) {
			// DataSize is at offset 28: Magic(8) + Version(4) + Key(8) + Flags(8)
			return o.off + 28, []byte{0, 0, 0, 0, 0, 0, 0x10, 0}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			stor := openAbortTestStorage(t, root, true)
			objs := writeRecObjs(t, stor, 1, 2, 3, 4)
			closeAbortTestStorage(t, stor)
			size := fileSize(t, volFile(root))

			off, b := tc.damage(objs[1])
			modifyFile(t, volFile(root), func(fd *os.File) {
				if _, err := fd.WriteAt(b, int64(off)); err != nil {
					t.Fatalf("WriteAt: %v", err)
				}
			})

			stor = openAbortTestStorage(t, root, false)
			defer closeAbortTestStorage(t, stor)
			if got := fileSize(t, volFile(root)); got != size {
				t.Fatalf("volume size changed after open: got %d, want %d", got, size)
			}
			survived := []recObj{objs[0], objs[2], objs[3]}
			checkListed(t, stor, survived, nil)
			for _, o := range survived {
				if got := readObj(t, stor, o.key, o.off); !bytes.Equal(got, o.data) {
					t.Fatalf("key=%d data mismatch", o.key)
				}
			}
			// appends go after the untouched tail
			next := writeRecObjs(t, stor, 5)
			if next[0].off != size {
				t.Fatalf("new object offset: got %d, want %d", next[0].off, size)
			}
		})
	}
}

// Corrupted data with intact structure is reported as checksum mismatch and never
// truncated, even for the last needle.
func TestChecksumMismatchIsKept(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2, 3)
	closeAbortTestStorage(t, stor)
	size := fileSize(t, volFile(root))

	modifyFile(t, volFile(root), func(fd *os.File) {
		for _, o := range []recObj{objs[1], objs[2]} {
			flipped := []byte{^o.data[7]}
			if _, err := fd.WriteAt(flipped, int64(o.off+needle.DataShift+7)); err != nil {
				t.Fatalf("WriteAt: %v", err)
			}
		}
	})

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	if got := fileSize(t, volFile(root)); got != size {
		t.Fatalf("volume size changed after open: got %d, want %d", got, size)
	}
	checkListed(t, stor, objs, map[uint64]bool{2: true, 3: true})
}

// The scan made on open is reused by the first listing only while the volume is unmodified.
func TestRecoveryScanCache(t *testing.T) {
	root := t.TempDir()
	stor := openAbortTestStorage(t, root, true)
	objs := writeRecObjs(t, stor, 1, 2)
	closeAbortTestStorage(t, stor)

	stor = openAbortTestStorage(t, root, false)
	defer closeAbortTestStorage(t, stor)
	checkListed(t, stor, objs, nil) // served from the open scan
	checkListed(t, stor, objs, nil) // fresh scan

	closeAbortTestStorage(t, stor)
	stor = openAbortTestStorage(t, root, false)
	more := writeRecObjs(t, stor, 3) // drops the open scan
	checkListed(t, stor, append(objs, more...), nil)
	if err := stor.MarkDeleteObject(t.Context(), 0, 1, objs[0].off); err != nil {
		t.Fatalf("MarkDeleteObject: %v", err)
	}
	listed, err := stor.ListObjects(t.Context(), 0)
	if err != nil || len(listed) != 3 || !listed[0].Flags.Deleted {
		t.Fatalf("after delete: %+v %v", listed, err)
	}
}
