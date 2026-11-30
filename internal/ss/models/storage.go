package models

import (
	"context"
	"io"

	"go.opentelemetry.io/otel/metric"
)

type ReadAtCloser interface {
	io.ReaderAt
	io.Closer
}

type WriteAtCloser interface {
	io.WriterAt
	io.Closer
}

// ObjectWriter is returned by Storage.PutObjectWriter.
type ObjectWriter interface {
	io.WriteCloser
	// Offset returns object (needle) offset in the volume. The offset is assigned when
	// the writer gets its turn in the volume write queue, so it is valid only after Close() returned nil.
	Offset() uint64
}

type VolumeSpaceUsage struct {
	Free             uint64  // space that can be written by new objects
	Used             uint64  // space used by all objects
}

type Volume struct {
	Key              uint64  // volume identification key 
	Space            VolumeSpaceUsage
}

type VolumeStat struct {
	Info             Volume
	ObjectsCount     uint
	PendingReads     int
	RunningReads     int
	PendingWrites    int
	PendingKiB       int // pending writes total size
}

type ObjFlags struct {
	Deleted          bool
	CsMismatched     bool
	// Others will be added as needed
}

type ObjInfo struct {
	Key              uint64
	Flags            ObjFlags
	MetaSize         uint64
	DataSize         uint64
	Offset           uint64
}

type StorageStats struct {
	PendingWrites    int
	PendingReads     int
	PendingDeletes   int
	RunningReads     int
	Volumes          []VolumeStat
	WriteBufferSzs   int
}

// Relocation describes where a needle copied by compaction lives in the new volume file.
type Relocation struct {
	Key      uint64
	OldOff   uint64 // needle offset in the source volume file
	NewOff   uint64 // needle offset in the compacted volume file
	DataSize uint64
}

// Compaction is an in-progress volume compaction returned by Storage.BeginCompaction.
// Exactly one of Commit (successful) or Abort must finish it.
type Compaction interface {
	// Relocations returns copied needles in offset order. Valid until Commit or Abort.
	Relocations() []Relocation

	// Commit atomically replaces the source volume file with the compacted one.
	// Needles for which @isStillLive returns false (deleted after they were copied)
	// are marked deleted in the new file first. Must be called while the caller blocks
	// index changes of this volume, so that @isStillLive and the swapped volume agree.
	// On error the source volume is untouched and the caller must Abort.
	Commit(ctx context.Context, isStillLive func(Relocation) bool) error

	// Abort removes the temporary file. Idempotent, no-op after successful Commit.
	Abort() error
}

// StorageMetrics are OpenTelemetry instruments of storage. Names, units and
// attributes are described in SEMCONV.md (haystack.volume.*, haystack.object.*).
type StorageMetrics struct {
	IODuration         metric.Float64Histogram // haystack.volume.io.duration, s; {volume.id, io.operation}
	IO                 metric.Int64Counter     // haystack.volume.io, By; {volume.id, disk.io.direction}
	IOErrors           metric.Int64Counter     // haystack.volume.io.errors, {error}; {volume.id, io.operation, error.type}
	AbortedWrites      metric.Int64Counter     // haystack.object.write.aborted, {object}; {volume.id}
	RecoveryDiscarded  metric.Int64Counter     // haystack.volume.recovery.discarded, By; {volume.id}
	CompactionProgress metric.Float64Gauge     // haystack.compaction.progress, 1; {volume.id}
}
/*
Storage provides abstraction to work with storage as a set of opened volumes.
All operations are synchronous.
Storage provides its statistics and metrics for observability and logging.
Storage provides put and get descriptors for user asynchronous read and write
and implementation guarantee read-after-write consistancy and that reads and writes 
from several threads are not overlap
Methods return os errors, ErrValidation or io errors

Volume Api is also proviede for user in purpose of future offline
compaction and SS split implementation

See storage implementation for recomendation of batching io stream
*/
type Storage interface {
	// Storage must return volume key when creating it.
	// @maxSz is max allowed size for volume.
	// @name is path (relative or absolute depend on implementation)
	// of volume.
	AddVolume(ctx context.Context, name string, maxSz uint64) (uint64, error)

	// Return current Storage state, see StorageStats
	Stats(ctx context.Context) *StorageStats

	// Deletes the whole volume and releasing memory it used
	RemoveVolume(ctx context.Context, volKey uint64) error

	// return currently used volumes list, see Volume
	ListVolumes(ctx context.Context) ([]Volume, error)

	// return objects meta info for specified volume, see ObjMeta
	ListObjects(ctx context.Context, volKey uint64) ([]ObjInfo, error)

	// BeginCompaction starts online compaction of volume @volKey: needles for which
	// @isLive returns true are copied, in offset order, into a new file of the same
	// volume key and the new file is synced once. The source volume stays fully
	// readable and deletable meanwhile. Caller must guarantee that nothing is written
	// to the volume from BeginCompaction until Compaction.Commit or Abort returns.
	//
	// Only one compaction per volume may be in progress, otherwise ErrExists is returned.
	// On ctx cancellation the temporary file is removed and ctx error is returned.
	BeginCompaction(ctx context.Context, volKey uint64, isLive func(ObjInfo) bool) (Compaction, error)

	// PutObjectWriter creates ObjectWriter to which object data must be written.
	// It reserves space for the object in the volume, but the object position is
	// assigned only when the writer gets its turn in the volume write queue (on first Write).
	// You must write exactly dataSize bytes to it, otherwise Close() returns ErrObjValidation
	// and the unfinished object is discarded from the volume as if it was never written.
	//
	// Object offset is available via ObjectWriter.Offset() after successful Close(). It is an
	// ErrValidation to call GetObjectReader or MarkDeleteObject on object, which io was not closed yet.
	//
	// For PutObjectWriter Close should be offloaded
	// (since it make block for a lot of time) to coroutine like that
	//
	//	io, err := PutObjectWriter(...)
	//	...
	//	ch := make(chan error, 1)
	//	go func(){ err := io.Close(); ch<- err; close(ch) }()
	//	select {
	//	case <-ctx.Done():
	//		...
	//	case err := <-ch:
	//		...
	//	}
	//
	// On errored Close() the object is not stored and full object write should be retried.
	// On successfull Close() data must be fully written, synced and can be read by GetObjectReader.
	PutObjectWriter(volKey, objKey, dataSize uint64) (ObjectWriter, error)

	// GetObjectReader creates io.ReadCloser from which object data can be read
	// data can be read until io.EOF or until io.Close() called.
	// User should remember the size of requested object himself.
	GetObjectReader(volKey, objKey, off uint64) (io.ReadCloser, error)

	// Mark object as deleted. To actually remove CompactVolume or RemoveVolume must be called on this volume
	MarkDeleteObject(ctx context.Context, volKey, objKey, off uint64) (error)

	// Close all volumes, flushing all buffers and free inmem state
	// all references provided by interface must not be used after Close.
	Close(ctx context.Context) error
}