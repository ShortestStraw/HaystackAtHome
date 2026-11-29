package storage

import (
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/storage/needle"
	"HaystackAtHome/internal/ss/storage/volume"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
)

/*
	Online volume compaction.

	Space of deleted needles is reclaimed by rewriting the volume file without them.
	The rewrite keeps the volume key: the compacted copy is built in <root>/.compact.<key>
	and then renamed over <root>/.volume.<key>, so volume keys stay dense (allocator
	and startup volume creation rely on keys 0..n-1) and a crash at any point leaves
	either the old file or the new one, never a mix. A leftover .compact.<key> is
	removed on the next storage open.

	Compaction is split in two phases so that the caller (service) can keep its index
	consistent with the disk:
	  1. BeginCompaction copies live needles. It may take long and runs with the source
	     volume fully readable and deletable. Only writes must be stopped by the caller
	     (service seals the volume and drains its writers), because needles appended
	     after the scan would not be copied. Commit refuses to swap if the source grew.
	  2. Commit marks needles deleted meanwhile in the copy, syncs it, renames it over
	     the source and swaps the in-memory volume. It runs under the caller's index
	     lock, so it is kept short: no data copy happens here.

	Needles are copied raw (header, data, footer bytes as they are): offsets of live
	needles change, nothing else. Readers opened on the old file before the swap keep
	reading it: the old *volume.Volume is closed in background when its refcnt drops,
	the unlinked file lives until then.

	Compacted file header carries source generation + 1, so a file of the same key can
	be told from its predecessor in logs and future tooling.

	Failure policy: anything before the rename fails cleanly (source untouched, caller
	Aborts). Rename itself either happens or not. If the storage root cannot be synced
	after the rename, the on-disk state is unknown and storage panics.
*/

const compactCopyChunk = 1024 * 1024

// compactName is the temporary file name of volume @volKey compaction, relative to storage root.
func compactName(volKey uint64) string {
	return fmt.Sprintf("%s%d", compactPrefix, volKey)
}

// volName is the volume file name of volume @volKey, relative to storage root.
func volName(volKey uint64) string {
	return fmt.Sprintf("%s%d", volPrefix, volKey)
}

// removeCompactionLeftovers removes temporary files of compactions that did not
// reach their rename. Must be called before volumes are opened.
func (stor *Storage) removeCompactionLeftovers(entries []fs.DirEntry) error {
	removed := false
	for _, e := range entries {
		if !e.Type().IsRegular() || !strings.HasPrefix(e.Name(), compactPrefix) {
			continue
		}
		if stor.logger != nil {
			stor.logger.Warn("removing leftover of interrupted compaction", "path", e.Name())
		}
		if err := stor.root.Remove(e.Name()); err != nil {
			return fmt.Errorf("failed to remove compaction leftover '%s': %w", e.Name(), err)
		}
		removed = true
	}
	if removed {
		return stor.syncRoot()
	}
	return nil
}

func (stor *Storage) metricsCompactionProgress(volKey uint64, progress float64) {
	if stor.metrics != nil && stor.metrics.Compaction != nil {
		stor.metrics.Compaction.WithLabelValues(stor.volPath(volKey), "from").Set(progress)
	}
}

func (stor *Storage) metricsCompactionDone(volKey uint64) {
	if stor.metrics != nil && stor.metrics.Compaction != nil {
		stor.metrics.Compaction.DeleteLabelValues(stor.volPath(volKey), "from")
	}
}

// lockedReader is a source volume reader taking the volCtx read lock around every
// ReadAt, as objReader does, so it never overlaps with operations that need the
// write lock (delete marking, truncation, volume close).
type lockedReader struct {
	vol *volCtx
	rd  *volume.VolumeReader
}

func (lr *lockedReader) ReadAt(p []byte, off int64) (int, error) {
	lr.vol.lock.RLock()
	defer lr.vol.lock.RUnlock()
	return lr.rd.ReadAt(p, off)
}

func (lr *lockedReader) Close() error {
	return lr.rd.Close()
}

// compaction implements models.Compaction, see package comment above.
type compaction struct {
	stor    *Storage
	vol     *volCtx // source volume context, its v is swapped on Commit
	volKey  uint64
	srcSize uint64 // source size when it was scanned, Commit requires it unchanged
	tmp     *volume.Volume
	relocs  []models.Relocation
	done    bool // committed or aborted
}

// idle reports whether no writer holds or waits for the volume write turn.
// must be called under volCtx lock
func (vc *volCtx) idle() bool {
	return !vc.busy && vc.wq.Len() == 0
}

func (stor *Storage) BeginCompaction(ctx context.Context, volKey uint64, isLive func(models.ObjInfo) bool) (models.Compaction, error) {
	if isLive == nil {
		return nil, models.NewErrInvalidParams("isLive must be non-nil")
	}

	// volsMtx is held only to claim the volume: the copy below may take long and
	// must not block volume addition/removal. Commit checks the volume is still there.
	stor.volsMtx.RLock()
	vol, ok := stor.vol[volKey]
	stor.volsMtx.RUnlock()
	if !ok {
		return nil, models.NewErrNotFound(fmt.Sprintf("No volume with key '%d'", volKey))
	}

	// claim the volume for this compaction and pin the source file
	vol.lock.Lock()
	if vol.compacting {
		vol.lock.Unlock()
		return nil, models.NewErrExists(fmt.Sprintf("compaction of volume '%d' is already in progress", volKey))
	}
	if !vol.idle() {
		vol.lock.Unlock()
		return nil, models.NewErrInvalidParams(fmt.Sprintf("volume '%d' has active writers, compaction requires sealed volume", volKey))
	}
	src := vol.v
	rd := src.Reader()
	if rd == nil {
		vol.lock.Unlock()
		return nil, fmt.Errorf("volume '%d' is closing: %w", volKey, os.ErrClosed)
	}
	vol.compacting = true
	vol.scan = nil // scan below is made for compaction only
	srcRd := &lockedReader{vol: vol, rd: rd}
	vol.lock.Unlock()

	c := &compaction{
		stor:   stor,
		vol:    vol,
		volKey: volKey,
	}
	defer srcRd.Close()

	if err := c.copyLive(ctx, src, srcRd, isLive); err != nil {
		_ = c.Abort()
		if stor.logger != nil {
			stor.logger.Error("compaction failed", "vol", stor.volPath(volKey), "err", err)
		}
		return nil, err
	}
	return c, nil
}

// copyLive builds the compacted file: scans @src and copies live needles raw.
func (c *compaction) copyLive(ctx context.Context, src *volume.Volume, srcRd models.ReadAtCloser, isLive func(models.ObjInfo) bool) error {
	stor := c.stor
	stor.metricsCompactionProgress(c.volKey, 0)

	c.srcSize, _ = src.Size()
	scan, err := stor.scanVolumeWith(ctx, src, srcRd)
	if err != nil {
		return fmt.Errorf("failed to scan volume for compaction: %w", err)
	}

	hdr := src.Header()
	var logg = stor.logger
	if logg != nil {
		logg = logg.With("vol", compactName(c.volKey))
	}
	c.tmp, err = volume.CreateAndOpenGen(stor.root.Name()+"/"+compactName(c.volKey), hdr.Id, hdr.MaxSize, hdr.Generation+1, logg)
	if err != nil {
		return fmt.Errorf("failed to create compaction file: %w", err)
	}

	wr := c.tmp.Writer()
	defer wr.Close()

	buf := make([]byte, compactCopyChunk)
	c.relocs = make([]models.Relocation, 0, len(scan.objs))
	var copied uint64
	for i, obj := range scan.objs {
		if !isLive(obj) {
			continue
		}
		newOff, _ := c.tmp.Size()
		size := needle.CalcNeedleSize(obj.DataSize)
		if err := copyRange(ctx, wr, srcRd, obj.Offset, size, buf); err != nil {
			return fmt.Errorf("failed to copy needle key '%d' at '%d': %w", obj.Key, obj.Offset, err)
		}
		if end, _ := c.tmp.Size(); end != newOff+size {
			return fmt.Errorf("compaction file tail at '%d' after needle key '%d', want '%d'", end, obj.Key, newOff+size)
		}
		c.relocs = append(c.relocs, models.Relocation{
			Key:      obj.Key,
			OldOff:   obj.Offset,
			NewOff:   newOff,
			DataSize: obj.DataSize,
		})
		copied += size
		stor.metricsCompactionProgress(c.volKey, float64(i+1)/float64(len(scan.objs)))
	}

	if err := c.tmp.Sync(); err != nil {
		return fmt.Errorf("failed to sync compaction file: %w", err)
	}
	stor.metricsCompactionProgress(c.volKey, 1)

	if stor.logger != nil {
		stor.logger.Info("compaction copy finished", "vol", stor.volPath(c.volKey),
			"scanned", len(scan.objs), "copied", len(c.relocs), "copiedBytes", copied, "srcSize", c.srcSize)
	}
	return nil
}

// copyRange copies @size bytes at @off of @rd to @wr in chunks of len(@buf), checking ctx between chunks.
func copyRange(ctx context.Context, wr io.Writer, rd io.ReaderAt, off, size uint64, buf []byte) error {
	for done := uint64(0); done < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(uint64(len(buf)), size-done)
		if _, err := rd.ReadAt(buf[:n], int64(off+done)); err != nil {
			return fmt.Errorf("read: %w", err)
		}
		if _, err := wr.Write(buf[:n]); err != nil {
			return fmt.Errorf("write: %w", err)
		}
		done += n
	}
	return nil
}

func (c *compaction) Relocations() []models.Relocation {
	return c.relocs
}

func (c *compaction) Commit(ctx context.Context, isStillLive func(models.Relocation) bool) error {
	if c.done {
		return models.NewErrInvalidParams("compaction is already finished")
	}
	if isStillLive == nil {
		return models.NewErrInvalidParams("isStillLive must be non-nil")
	}
	stor := c.stor

	// 1. needles deleted while they were copied are deleted in the copy too
	if err := c.markLateDeletes(ctx, isStillLive); err != nil {
		return err
	}

	// 2. the copy is complete and durable (file content only, its name is not yet)
	if err := c.tmp.Sync(); err != nil {
		return fmt.Errorf("failed to sync compaction file: %w", err)
	}

	// 3-4. swap files on disk and the volume in memory under the volume lock, so
	// readers and deleters see either the old or the new volume, never a mix.
	stor.volsMtx.RLock()
	defer stor.volsMtx.RUnlock()
	if cur, ok := stor.vol[c.volKey]; !ok || cur != c.vol {
		return models.NewErrNotFound(fmt.Sprintf("volume '%d' was removed during compaction", c.volKey))
	}

	c.vol.lock.Lock()
	defer c.vol.lock.Unlock()

	if !c.vol.idle() {
		// writes were not stopped: a writer may be appending right now, swapping would lose it
		return models.NewErrInvalidParams(fmt.Sprintf("volume '%d' has active writers, compaction cannot commit", c.volKey))
	}
	if size, _ := c.vol.v.Size(); size != c.srcSize {
		return models.NewErrInvalidParams(fmt.Sprintf("volume '%d' changed size from '%d' to '%d' during compaction, needles would be lost",
			c.volKey, c.srcSize, size))
	}

	old := c.vol.v
	rootDir := stor.root.Name()
	if err := os.Rename(rootDir+"/"+compactName(c.volKey), rootDir+"/"+volName(c.volKey)); err != nil {
		return fmt.Errorf("failed to rename compaction file over volume: %w", err)
	}
	var fatalErr error
	if err := stor.syncRoot(); err != nil {
		// rename may or may not be durable, the next open may see either file, so storage
		// cannot continue. The swap below still keeps memory consistent with the renamed file.
		fatalErr = models.NewErrFatal(fmt.Errorf("failed to sync storage root after compaction of volume '%d' replaced its file: %w", c.volKey, err))
		stor.fatal.Report(fatalErr)
	}

	newSize, _ := c.tmp.Size()
	c.vol.v = c.tmp
	c.vol.off = newSize
	c.vol.scan = nil
	c.vol.compacting = false
	c.done = true
	stor.metricsAddVol(c.volKey, newSize)
	stor.metricsCompactionDone(c.volKey)

	// 5. the old file is unlinked, close it when in-flight readers release it
	stor.bg.Add(1)
	stor.fatal.Go("storage close of replaced volume", func() {
		defer stor.bg.Done()
		if err := old.Close(); err != nil && stor.logger != nil {
			stor.logger.Error("failed to close replaced volume file", "vol", stor.volPath(c.volKey), "err", err)
		}
	})
	if fatalErr != nil {
		return fatalErr
	}

	if stor.logger != nil {
		stor.logger.Info("compaction committed", "vol", stor.volPath(c.volKey),
			"oldSize", c.srcSize, "newSize", newSize, "generation", c.tmp.Header().Generation)
	}
	return nil
}

// markLateDeletes marks deleted in the compaction file every copied needle that is not live anymore.
func (c *compaction) markLateDeletes(ctx context.Context, isStillLive func(models.Relocation) bool) error {
	var rw *volume.VolumeRewriter
	for _, r := range c.relocs {
		if isStillLive(r) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if rw == nil {
			rw = c.tmp.Rewriter()
			defer rw.Close()
		}
		// copied flags are the source flags, which were not deleted when the needle
		// was copied (or it was deleted meanwhile, then marking again is harmless)
		if err := needle.MarkDeleted(rw, needle.DefaultFlags, r.NewOff); err != nil {
			return fmt.Errorf("failed to mark needle key '%d' deleted in compaction file: %w", r.Key, err)
		}
		if c.stor.logger != nil {
			c.stor.logger.Info("needle deleted during compaction", "vol", c.stor.volPath(c.volKey), "key", r.Key)
		}
	}
	return nil
}

func (c *compaction) Abort() error {
	if c.done {
		return nil
	}
	c.done = true
	stor := c.stor

	var err error
	if c.tmp != nil {
		if cerr := c.tmp.Close(); cerr != nil {
			err = fmt.Errorf("failed to close compaction file: %w", cerr)
		}
		if rerr := stor.root.Remove(compactName(c.volKey)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			err = errors.Join(err, fmt.Errorf("failed to remove compaction file: %w", rerr))
		}
		c.tmp = nil
	}
	c.relocs = nil

	c.vol.lock.Lock()
	c.vol.compacting = false
	c.vol.lock.Unlock()
	stor.metricsCompactionDone(c.volKey)

	if stor.logger != nil {
		stor.logger.Warn("compaction aborted", "vol", stor.volPath(c.volKey), "err", err)
	}
	return err
}
