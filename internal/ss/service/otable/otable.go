// Object info table: maps [objKey] -> [OInfo, volKey] across multiple volumes.
// The core of the SS service. Designed to store several GiB of object info.
package otable

import (
	"HaystackAtHome/internal/ss/models"
)

// TODO: Flags and VolKey can be compressed into a common 32-bit field.
type OInfo struct {
	Off      uint64
	DataSize uint64
	Flags    models.ObjFlags
}

// OInfoExt is OInfo extended with the object key and the volume it lives in.
type OInfoExt struct {
	OInfo
	Key    uint64
	VolKey uint64
}

// From populates oi from objInfo and returns oi for chaining.
func (oi *OInfo) From(objInfo *models.ObjInfo) *OInfo {
	oi.DataSize = objInfo.DataSize
	oi.Flags = objInfo.Flags
	oi.Off = objInfo.Offset
	return oi
}

type VolInfo struct {
	maxSize     uint64
	curSize     uint64
	deletedSize uint64 // data bytes of soft-deleted objects, reclaimable by compaction
	volKey      uint64
	m           map[uint64]OInfo // persistent data (already on-disk)
}

func newVolInfo(maxSize, volKey uint64) *VolInfo {
	return &VolInfo{
		m:       make(map[uint64]OInfo),
		maxSize: maxSize,
		volKey:  volKey,
	}
}

func (vi *VolInfo) numObjects() int     { return len(vi.m) }
func (vi *VolInfo) maximumSize() uint64 { return vi.maxSize }
func (vi *VolInfo) currentSize() uint64 { return vi.curSize }

// addObj stores oi for objKey and returns the previous value (zero if new).
// curSize accumulates every added object (volume files are append-only, so it
// is the written data volume); deletedSize accounts objects added already deleted
// (index rebuilt from disk after restart).
func (vi *VolInfo) addObj(objKey uint64, oi OInfo) OInfo {
	old, ok := vi.m[objKey]
	vi.m[objKey] = oi
	vi.curSize += oi.DataSize
	if oi.Flags.Deleted {
		vi.deletedSize += oi.DataSize
	}
	if ok {
		return old
	}
	return OInfo{}
}

type OTable struct {
	m    map[uint64]uint64    // [objKey -> volKey]
	vols map[uint64]*VolInfo  // [volKey -> *VolInfo]
}

func New() *OTable {
	return &OTable{
		m:    make(map[uint64]uint64),
		vols: make(map[uint64]*VolInfo),
	}
}

// AddVolume registers a volume. Returns ErrExists if it already exists.
func (ot *OTable) AddVolume(vol models.Volume) error {
	if _, ok := ot.vols[vol.Key]; ok {
		return models.NewErrExists("volume already exists")
	}
	ot.vols[vol.Key] = newVolInfo(vol.Space.Free+vol.Space.Used, vol.Key)
	return nil
}

// DelVolume removes a volume and all its objects from the index.
// Returns ErrNotFound if the volume does not exist.
func (ot *OTable) DelVolume(volKey uint64) error {
	vi, ok := ot.vols[volKey]
	if !ok {
		return models.NewErrNotFound("no such volume")
	}
	for objKey := range vi.m {
		delete(ot.m, objKey)
	}
	delete(ot.vols, volKey)
	return nil
}

// NumObjects returns the object count for a volume, or -1 if it does not exist.
func (ot *OTable) NumObjects(volKey uint64) int {
	vi, ok := ot.vols[volKey]
	if !ok {
		return -1
	}
	return vi.numObjects()
}

// MaxSize returns the maximum capacity of a volume (0 if not found).
func (ot *OTable) MaxSize(volKey uint64) uint64 {
	vi, ok := ot.vols[volKey]
	if !ok {
		return 0
	}
	return vi.maximumSize()
}

// CurrentSize returns the accumulated written bytes of a volume (0 if not found).
func (ot *OTable) CurrentSize(volKey uint64) uint64 {
	vi, ok := ot.vols[volKey]
	if !ok {
		return 0
	}
	return vi.currentSize()
}

// Counts returns numbers of live and soft-deleted indexed objects of a volume.
// It walks the volume map, which is cheap enough for periodic metrics collection.
func (ot *OTable) Counts(volKey uint64) (live, deleted int) {
	vi, ok := ot.vols[volKey]
	if !ok {
		return 0, 0
	}
	for _, oi := range vi.m {
		if oi.Flags.Deleted {
			deleted++
		} else {
			live++
		}
	}
	return live, deleted
}

// DeletedSize returns data bytes of soft-deleted objects of a volume (0 if not found).
func (ot *OTable) DeletedSize(volKey uint64) uint64 {
	vi, ok := ot.vols[volKey]
	if !ok {
		return 0
	}
	return vi.deletedSize
}

// VolumeKeys returns keys of all registered volumes in no particular order.
func (ot *OTable) VolumeKeys() []uint64 {
	keys := make([]uint64, 0, len(ot.vols))
	for k := range ot.vols {
		keys = append(keys, k)
	}
	return keys
}

// HasVolume reports whether the volume is registered.
func (ot *OTable) HasVolume(volKey uint64) bool {
	_, ok := ot.vols[volKey]
	return ok
}

// LiveOffsets returns [objKey -> Off] of not deleted objects of a volume (nil if not found).
func (ot *OTable) LiveOffsets(volKey uint64) map[uint64]uint64 {
	vi, ok := ot.vols[volKey]
	if !ok {
		return nil
	}
	live := make(map[uint64]uint64, len(vi.m))
	for k, oi := range vi.m {
		if !oi.Flags.Deleted {
			live[k] = oi.Off
		}
	}
	return live
}

// ReplaceVolume rebuilds the index of a compacted volume from the compaction result:
// @relocs are the objects copied into the new volume file, in offset order.
// Relocation for which @isStillLive returns true keeps its index entry at NewOff;
// one for which it returns false but whose entry still points to this volume at
// OldOff was deleted after the copy and is kept as deleted at NewOff (that is what
// the new file holds). Objects not copied are dropped from the index unless the key
// was reused by another volume meanwhile. Sizes are recomputed the same way an
// index rebuilt from the new file would have them.
// Returns ErrNotFound if the volume does not exist.
func (ot *OTable) ReplaceVolume(volKey uint64, relocs []models.Relocation, isStillLive func(models.Relocation) bool) error {
	vi, ok := ot.vols[volKey]
	if !ok {
		return models.NewErrNotFound("no such volume")
	}
	nvi := newVolInfo(vi.maxSize, volKey)
	for _, r := range relocs {
		if vk, ok := ot.m[r.Key]; !ok || vk != volKey {
			continue // key was deleted here and reused by another volume
		}
		oi, ok := vi.m[r.Key]
		if !ok || oi.Off != r.OldOff {
			continue
		}
		oi.Off = r.NewOff
		if !isStillLive(r) {
			oi.Flags.Deleted = true
		}
		nvi.addObj(r.Key, oi)
	}
	for k := range vi.m {
		if _, kept := nvi.m[k]; kept {
			continue
		}
		if vk, ok := ot.m[k]; ok && vk == volKey {
			delete(ot.m, k)
		}
	}
	ot.vols[volKey] = nvi
	return nil
}

// AddObj records obj into the given volume and returns the previous OInfo for
// that key (zero value if new). Returns zero silently if the volume is unknown.
// If the key previously lived in a different volume it is moved out of that volume.
func (ot *OTable) AddObj(volKey uint64, obj models.ObjInfo) OInfo {
	vi, ok := ot.vols[volKey]
	if !ok {
		return OInfo{}
	}

	var new_oi OInfo
	new_oi.From(&obj)

	// Move: evict from old volume when the object is migrating.
	if oldVolKey, exists := ot.m[obj.Key]; exists && oldVolKey != volKey {
		if oldVi, ok := ot.vols[oldVolKey]; ok {
			delete(oldVi.m, obj.Key)
		}
	}

	ot.m[obj.Key] = volKey
	return vi.addObj(obj.Key, new_oi)
}

// Lookup returns the OInfo for key. ErrNotFound if not found.
func (ot *OTable) Lookup(key uint64) (OInfo, error) {
	volKey, ok := ot.m[key]
	if !ok {
		return OInfo{}, models.NewErrNotFound("no obj with such key")
	}
	vi, ok := ot.vols[volKey]
	if !ok {
		return OInfo{}, models.NewErrNotFound("no obj with such key")
	}
	return vi.m[key], nil
}

// LookupExt returns OInfoExt (including VolKey) for key. ErrNotFound if not found.
func (ot *OTable) LookupExt(key uint64) (OInfoExt, error) {
	volKey, ok := ot.m[key]
	if !ok {
		return OInfoExt{}, models.NewErrNotFound("no obj with such key")
	}
	vi, ok := ot.vols[volKey]
	if !ok {
		return OInfoExt{}, models.NewErrNotFound("no obj with such key")
	}
	return OInfoExt{OInfo: vi.m[key], Key: key, VolKey: volKey}, nil
}

// List returns all objects across all volumes, including soft-deleted ones.
func (ot *OTable) List() []OInfoExt {
	lst := make([]OInfoExt, 0, len(ot.m))
	for _, vi := range ot.vols {
		for k, oi := range vi.m {
			lst = append(lst, OInfoExt{OInfo: oi, Key: k, VolKey: vi.volKey})
		}
	}
	return lst
}

// MarkDeleted soft-deletes key. ErrNotFound if not found.
func (ot *OTable) MarkDeleted(key uint64) error {
	volKey, ok := ot.m[key]
	if !ok {
		return models.NewErrNotFound("no obj with such key")
	}
	vi, ok := ot.vols[volKey]
	if !ok {
		return models.NewErrNotFound("no obj with such key")
	}
	oi := vi.m[key]
	if !oi.Flags.Deleted {
		vi.deletedSize += oi.DataSize
	}
	oi.Flags.Deleted = true
	vi.m[key] = oi
	return nil
}

// DelObj removes key from the table. ErrNotFound if not found.
func (ot *OTable) DelObj(key uint64) error {
	volKey, ok := ot.m[key]
	if !ok {
		return models.NewErrNotFound("no obj with such key")
	}
	vi, ok := ot.vols[volKey]
	if !ok {
		return models.NewErrNotFound("no obj with such key")
	}
	delete(vi.m, key)
	delete(ot.m, key)
	return nil
}

// ObjNum returns the total number of objects across all volumes.
func (ot *OTable) ObjNum() uint32 {
	return uint32(len(ot.m))
}
