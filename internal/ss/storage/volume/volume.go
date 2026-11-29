// Volume package implements Volume structures (Volume, VolumeHeader) and io interface
// Volume is the IO interface that SS storage use to communicate with filesystem
package volume

import (
	"HaystackAtHome/internal/ss/models"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lunixbochs/struc"
	"golang.org/x/sys/unix"
)

type HeaderValidationError struct {
	msg  string
}

func (e *HeaderValidationError) Error() string {
	return e.msg
}

const (
	version1 = 1

	headerMagic uint64 = 0xFEDCBA401F5EE90B
	currentVersion = version1

	headerOndiskSize int = 40 // in bytes
	maxPendingReads = 128
)

// Storage service volume.$i ondisk header. Big endian. Must be @volumeHeaderOndiskSize bytes long in raw format.
// Reserved[0] holds the volume generation (see Header.Generation); volumes written before
// generations were introduced have it zeroed, which is a valid generation 0.
type headerOndisk struct {
	Magic     uint64     `struc:"uint64,big"`
	Id        uint64     `struc:"uint64,big"`
	MaxSize   uint64     `struc:"uint64,big"`
	Version   uint32     `struc:"uint32,big"`
	Reserved  [3]uint32  `struc:"[3]uint32,big"`
}

func validateHeader(header *headerOndisk) error {
	hdrOndiskSzActual, err := struc.Sizeof(header)
	if err != nil {
		return &HeaderValidationError{ 
			msg: fmt.Sprintf("header proto error: %s", err.Error()),
		}
	}

	if hdrOndiskSzActual != headerOndiskSize {
		return &HeaderValidationError{ 
			msg: fmt.Sprintf("header proto size mismatched: expected '%d', got '%d'", headerOndiskSize, hdrOndiskSzActual),
		}
	}

	if header.Magic != headerMagic {
		return &HeaderValidationError{ 
			msg: fmt.Sprintf("Magic number differ, expected '%x', got '%x'", headerMagic, header.Magic),
		}
	}

	if header.Version < version1 || header.Version > currentVersion {
		return &HeaderValidationError{ 
			msg: fmt.Sprintf("Unsupported header version '%d", header.Version),
		}
	}

	return nil
}

// Storage service volume.$i header in memory representation
type Header struct {
	Id        uint64
	MaxSize   uint64
	Version   uint32
	// Generation is incremented every time the volume file is rewritten (compaction),
	// so a file of the same volume key can be told from its predecessor. Stored in Reserved[0].
	Generation uint32
}

func headerFrom(headerOndisk *headerOndisk) (header Header) {
	return Header{
		Id:         headerOndisk.Id,
		MaxSize:    headerOndisk.MaxSize,
		Version:    headerOndisk.Version,
		Generation: headerOndisk.Reserved[0],
	}
}

// Volume represents ondisk volume structure. It does not know anysing about
// objects encoding, it used to share static volume info and do reads and writes.
// It can produce and share descriptors for read and single for append.
// Volume cannot be descruct if any of VolumeDescriptor is in use.
// Thread safe. 
type Volume struct {
	header       Header  // immutable after init

	io           *os.File  // actual fd
	
	wrLock        *sync.Mutex  // used to sync writes, protect @cursor and @sync_offset
	cursor        atomic.Uint64  // file offset (since we only append it is file size + write page cache)
	sync_offset   uint64  // file offset at which os.File.Sync() was called last time
	last_sync_ms  time.Time  // last time when sync was called

	refcnt       *sync.WaitGroup // semaphore that Close() wait empty chan for termination
	close_st     bool

	logger       *slog.Logger
}

// Open existing volume and returns new *Volume instance with opened underlying volume's 
// file descriptor, inited io and filled volume header. Open does not modify logger settings. 
// Return os.Error on os.file errors and HeaderValidationError on volume header validation fail 
func Open(path string, logger *slog.Logger) (*Volume, error) {
	flags := os.O_RDWR | os.O_EXCL

	io, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, fmt.Errorf("Failed to open '%s': %w", path, err)
	}

	vol := &Volume{
		io: io,
		logger: logger,
		wrLock: &sync.Mutex{},
		refcnt: &sync.WaitGroup{},
	}

	headerOndisk := &headerOndisk{}
	if err = struc.Unpack(vol.io, headerOndisk); err != nil {
		_ = io.Close()
		return nil, fmt.Errorf("Failed to decode VolumeHeader '%s': %w", path, err)
	}

	if err = validateHeader(headerOndisk); err != nil {
		_ = io.Close()
		return nil, fmt.Errorf("Falied validation '%s': %w", path, err)
	}

	vol.header = headerFrom(headerOndisk)
	
	stat, err := vol.io.Stat()
	if err != nil {
		_ = io.Close()
		return nil, fmt.Errorf("Failed to decode VolumeHeader '%s': %w", path, err)
	}

	vol.cursor = atomic.Uint64{}
	vol.cursor.Store(uint64(stat.Size()))
	vol.sync_offset = uint64(stat.Size())
	vol.last_sync_ms = time.Now()

	// Seek the fd to end-of-file so that Write() appends correctly.
	// struc.Unpack above consumed only the header bytes, leaving the
	// OS file position at headerOndiskSize (40), not at stat.Size().
	// Without this seek every Write would overwrite existing needle data.
	if _, err = vol.io.Seek(0, 2); err != nil {
		_ = vol.io.Close()
		return nil, fmt.Errorf("Failed to seek to end of '%s': %w", path, err)
	}

	if vol.logger != nil {
		vol.logger.Info("Volume opened", "header", vol.header)
	}

	return vol, nil
}

// Creates new volume file, filled its header and return new *Volume instance 
func CreateAndOpen(path string, id uint64, maxSize uint64, logger *slog.Logger) (*Volume, error) {
	return CreateAndOpenGen(path, id, maxSize, 0, logger)
}

// CreateAndOpenGen is CreateAndOpen with explicit volume generation (see Header.Generation).
// Used when a volume is rewritten so the new file supersedes the old one.
func CreateAndOpenGen(path string, id uint64, maxSize uint64, generation uint32, logger *slog.Logger) (*Volume, error) {
	if path == "" || path == "." || path == ".." {
		return nil, models.NewErrInvalidParams(fmt.Sprintf("invalid path '%s'", path))
	}

	if maxSize < uint64(headerOndiskSize) {
		return nil, models.NewErrInvalidParams(fmt.Sprintf("maxSize '%d' is too low, must be at greater then 40", maxSize))
	}

	flags := os.O_RDWR | os.O_EXCL | os.O_CREATE

	io, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, fmt.Errorf("Failed to open '%s': %w", path, err)
	}

	vol := &Volume{
		io: io,
		logger: logger,
		wrLock: &sync.Mutex{},
		refcnt: &sync.WaitGroup{},
	}

	headerOndisk := &headerOndisk{
		Magic: headerMagic,
		Version: currentVersion,
		Id: id,
		MaxSize: maxSize,
		Reserved: [3]uint32{generation, 0, 0},
	}

	if err = validateHeader(headerOndisk); err != nil {
		_ = io.Close()
		return nil, fmt.Errorf("Falied validation '%s': %w", path, err)
	}

	struc.Pack(vol.io, headerOndisk) // internally shift cursor by @volumeHeaderOndiskSize

	vol.cursor = atomic.Uint64{}
	vol.cursor.Store(uint64(headerOndiskSize))
	vol.sync_offset = 0
	vol.last_sync_ms = time.Now()

	if err = vol.Sync(); err != nil {
		_ = io.Close()
		return nil, err
	}

	vol.header = headerFrom(headerOndisk)

	if vol.logger != nil {
		vol.logger.Info("Create new volume", "header", vol.header)
	}

	return vol, nil
}

func (vol *Volume) Reader() (*VolumeReader) { 
	if vol.close_st {
		return nil
	}
	
	vol.refcnt.Add(1)
	return &VolumeReader{
		vol: vol,
	}
}

func (vol *Volume) Writer() (*VolumeWriter) { 
	if vol.close_st {
		return nil
	}

	vol.refcnt.Add(1)
	return &VolumeWriter{
		vol: vol,
	}
}

func (vol *Volume) Rewriter() (*VolumeRewriter) {
	if vol.close_st {
		return nil
	}

	vol.refcnt.Add(1)
	return &VolumeRewriter{
		vol: vol,
	}
}
// Read only. do not modify values under returned pointer
func (vol *Volume) Header() (Header) { return vol.header }
// Since does not lock on access size result maybe approximate
func (vol *Volume) Size() (unsyced, synced uint64) { return vol.cursor.Load(), vol.sync_offset }
// length of ondisk VolumeHeader
func (vol *Volume) HeaderEnd() (int) { return headerOndiskSize }

// datasync flushes volume data and metadata needed to read it back (file size),
// skipping metadata like modification time. Volumes are append-only, so it is
// enough for durability of written needles.
func (vol *Volume) datasync() error {
	return unix.Fdatasync(int(vol.io.Fd()))
}

func (vol *Volume) Sync() (error) {
	vol.wrLock.Lock()
	defer vol.wrLock.Unlock()
	
	err := vol.datasync()
	
	if err != nil {
		if vol.logger != nil {
			vol.logger.Error("Sync error", "desc", err.Error())
		}
		return err
	}

	vol.sync_offset = vol.cursor.Load()

	if vol.logger != nil {
		vol.logger.Info("Sync", "offset", vol.sync_offset)
	}

	return err
}

// Truncate cuts the volume back to @off and makes the new size durable.
// It is used to discard an unfinished needle at the volume tail, so @off must lie in
// [HeaderEnd(), current size]. The caller must guarantee that no writer appends
// concurrently (storage holds the volume write turn) and that nobody reads beyond @off.
func (vol *Volume) Truncate(off uint64) error {
	vol.wrLock.Lock()
	defer vol.wrLock.Unlock()

	cursor := vol.cursor.Load()
	if off < uint64(headerOndiskSize) || off > cursor {
		return models.NewErrInvalidParams(fmt.Sprintf("truncate offset '%d' out of range [%d, %d]", off, headerOndiskSize, cursor))
	}

	if err := vol.io.Truncate(int64(off)); err != nil {
		return fmt.Errorf("failed to truncate volume to '%d': %w", off, err)
	}
	// writes go through the fd position, so move it back as well
	if _, err := vol.io.Seek(int64(off), io.SeekStart); err != nil {
		return fmt.Errorf("failed to seek volume to '%d': %w", off, err)
	}
	vol.cursor.Store(off)

	if err := vol.datasync(); err != nil {
		return fmt.Errorf("failed to sync truncated volume: %w", err)
	}
	vol.sync_offset = off

	if vol.logger != nil {
		vol.logger.Info("Truncate", "offset", off, "discarded", cursor-off)
	}
	return nil
}

// Close waits for readers and writers termination than close io and destruct Volume
// You must not use @vol after Close()
func (vol *Volume) Close() (err error) {
	vol.close_st = true
	vol.refcnt.Wait()

	if vol.cursor.Load() != vol.sync_offset {
		err = vol.Sync()
	}

	if err = vol.io.Close(); err != nil {
		if vol.logger != nil {
			vol.logger.Error("Close error", "desc", err.Error())
		}
	} else {
		if vol.logger != nil {
			vol.logger.Info("Closed noramlly")
		}
	}

	return err
}

/*
	VolumeReader, VolumeWriter, VolumeRewriter represents logical descriptors of SS volume.
	Volume can have unlimited number of Volume descriptors. Volume descriptors and their interfaces
	are thread safe.
*/

// VolumeReader implements models.ReadAtCloser interface
type VolumeReader struct {
	vol     *Volume  // link to underlying Volume
}

func (vr *VolumeReader) ReadAt(p []byte, off int64) (n int, err error) {
	cursor := vr.vol.cursor.Load()
	if uint64(off) >= cursor {
		return 0, io.EOF
	}
	end := uint64(len(p))
	if end + uint64(off) > cursor {
		end = cursor - uint64(off)
	}
	n, err = vr.vol.io.ReadAt(p[:end], off)

	if err != nil {
		if vr.vol.logger != nil {
			vr.vol.logger.Error("Read error", "desc", err.Error())
		}
	}

	if n != len(p) {
		err = io.EOF
	}

	return n, err
}

func (vr *VolumeReader) Close() (err error) {
	vr.vol.refcnt.Done()
	return nil
}

// VolumeWriter implements models.WriteAtCloser interface
type VolumeWriter struct {
	vol     *Volume       // link to underlying Volume
}

func (vw *VolumeWriter) Write(b []byte) (n int, err error) {
	vw.vol.wrLock.Lock()
	defer vw.vol.wrLock.Unlock()

	cursor := vw.vol.cursor.Load()
	to_write := len(b)
	if uint64(to_write) > vw.vol.header.MaxSize - cursor {
		to_write = int(vw.vol.header.MaxSize - cursor)
	}

	if to_write == 0 {
		return 0, io.EOF
	}

	n, err = vw.vol.io.Write(b[:to_write])
	vw.vol.cursor.Add(uint64(n))
	if err != nil {
		if vw.vol.logger != nil {
			vw.vol.logger.Error("Write error", "desc", err.Error())
		}
		return n, err
	}

	if to_write != len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (vw *VolumeWriter) Close() (err error) {
	vw.vol.refcnt.Done()
	return nil
}

func (vw *VolumeWriter) Sync() (err error) {
	return vw.vol.Sync()
}

type VolumeRewriter struct {
	vol     *Volume  // link to underlying Volume
}

// VolumeReader io.WriteAt implementation
func (vrw *VolumeRewriter) WriteAt(b []byte, off int64) (n int, err error) {
	vrw.vol.wrLock.Lock()
	defer vrw.vol.wrLock.Unlock()

	cursor := vrw.vol.cursor.Load()
	if uint64(off) >= cursor {
		return 0, io.EOF
	}

	end := uint64(len(b))
	if uint64(len(b)) + uint64(off) > cursor {
		end = cursor - uint64(off)
	}

	n, err = vrw.vol.io.WriteAt(b[:end], off)

	if end != uint64(len(b)) {
		err = io.EOF
	}

	if err != nil && err != io.EOF {
		if vrw.vol.logger != nil {
			vrw.vol.logger.Error("WriteAt error", "desc", err.Error())
		}
		return n, err
	}

	return n, err
}

func (vrw *VolumeRewriter) Sync() (err error) {
	return vrw.vol.Sync()
}

// VolumeRewriter io.Closer implementation
func (vrw *VolumeRewriter) Close() (err error) {
	vrw.vol.refcnt.Done()
	return nil
}