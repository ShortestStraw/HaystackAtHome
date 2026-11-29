package otable_test

import (
	"testing"

	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/service/otable"
)

// ── Compaction support ───────────────────────────────────────────────────────

func TestDeletedSize(t *testing.T) {
	ot := newTable()
	addVol(t, ot, 0)
	ot.AddObj(0, objInfo(10, 100, 0))
	ot.AddObj(0, objInfo(20, 200, 100))
	deleted := objInfo(30, 50, 300)
	deleted.Flags.Deleted = true
	ot.AddObj(0, deleted) // index rebuilt from disk counts deleted objects
	if got := ot.DeletedSize(0); got != 50 {
		t.Fatalf("DeletedSize after add: got %d want 50", got)
	}
	_ = ot.MarkDeleted(10)
	_ = ot.MarkDeleted(10) // second delete of the same object is not counted twice
	if got := ot.DeletedSize(0); got != 150 {
		t.Fatalf("DeletedSize after MarkDeleted: got %d want 150", got)
	}
	if got := ot.DeletedSize(7); got != 0 {
		t.Fatalf("DeletedSize of missing volume: got %d want 0", got)
	}
	if !ot.HasVolume(0) || ot.HasVolume(7) {
		t.Fatalf("HasVolume")
	}
	live := ot.LiveOffsets(0)
	if len(live) != 1 || live[20] != 100 {
		t.Fatalf("LiveOffsets: got %v want {20:100}", live)
	}
	if ot.LiveOffsets(7) != nil {
		t.Fatalf("LiveOffsets of missing volume must be nil")
	}
}

func TestReplaceVolume(t *testing.T) {
	ot := newTable()
	addVol(t, ot, 0)
	addVol(t, ot, 1)
	ot.AddObj(0, objInfo(10, 100, 40))   // live, relocated
	ot.AddObj(0, objInfo(20, 200, 240))  // deleted before compaction, not copied
	ot.AddObj(0, objInfo(30, 300, 540))  // deleted during copy
	ot.AddObj(0, objInfo(40, 400, 940))  // deleted before compaction, key reused by volume 1
	ot.AddObj(0, objInfo(50, 500, 1440)) // live, relocated
	_ = ot.MarkDeleted(20)
	_ = ot.MarkDeleted(40)
	ot.AddObj(1, objInfo(40, 10, 40))
	_ = ot.MarkDeleted(30)

	relocs := []models.Relocation{
		{Key: 10, OldOff: 40, NewOff: 40, DataSize: 100},
		{Key: 30, OldOff: 540, NewOff: 240, DataSize: 300},
		{Key: 50, OldOff: 1440, NewOff: 640, DataSize: 500},
	}
	stillLive := func(r models.Relocation) bool {
		ext, err := ot.LookupExt(r.Key)
		return err == nil && ext.VolKey == 0 && ext.Off == r.OldOff && !ext.Flags.Deleted
	}
	if err := ot.ReplaceVolume(0, relocs, stillLive); err != nil {
		t.Fatalf("ReplaceVolume: %v", err)
	}
	if err := ot.ReplaceVolume(7, relocs, stillLive); !isNotFound(err) {
		t.Fatalf("ReplaceVolume of missing volume: %v", err)
	}

	want := map[uint64]otable.OInfoExt{
		10: {OInfo: otable.OInfo{Off: 40, DataSize: 100}, Key: 10, VolKey: 0},
		30: {OInfo: otable.OInfo{Off: 240, DataSize: 300, Flags: models.ObjFlags{Deleted: true}}, Key: 30, VolKey: 0},
		50: {OInfo: otable.OInfo{Off: 640, DataSize: 500}, Key: 50, VolKey: 0},
		40: {OInfo: otable.OInfo{Off: 40, DataSize: 10}, Key: 40, VolKey: 1},
	}
	for k, w := range want {
		got, err := ot.LookupExt(k)
		if err != nil || got != w {
			t.Fatalf("key %d: got %+v err=%v, want %+v", k, got, err, w)
		}
	}
	if _, err := ot.LookupExt(20); !isNotFound(err) {
		t.Fatalf("dropped key 20 is still indexed: %v", err)
	}
	if n := ot.NumObjects(0); n != 3 {
		t.Fatalf("NumObjects: got %d want 3", n)
	}
	if got := ot.CurrentSize(0); got != 900 {
		t.Fatalf("CurrentSize: got %d want 900", got)
	}
	if got := ot.DeletedSize(0); got != 300 {
		t.Fatalf("DeletedSize: got %d want 300", got)
	}
	if got := ot.ObjNum(); got != 4 {
		t.Fatalf("ObjNum: got %d want 4", got)
	}
	if got := ot.MaxSize(0); got != defaultMaxSize {
		t.Fatalf("MaxSize: got %d want %d", got, defaultMaxSize)
	}
}
