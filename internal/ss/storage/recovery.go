package storage

import (
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/storage/needle"
	"HaystackAtHome/internal/ss/storage/volume"
	"context"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
)

/*
	Volume scan and recovery.

	Writes to a volume are sequential and every object is synced before it is acknowledged,
	so a crash can leave at most one unfinished needle per volume and it is always at the
	volume tail. Anything after the last valid needle is such a torn tail and is truncated
	when the volume is opened.

	Damage in the middle of the volume (bit rot, external modification) is different:
	valid needles follow it, so it must not be truncated. Scan skips such region by
	looking for the next needle header magic at needle alignment and accepting the
	candidate only if the whole needle validates (header, footer and checksum).

	Needle with valid structure but checksum mismatch is not damage of volume structure,
	it is reported with CsMismatched flag.
*/

const resyncChunkSize = 1024 * 1024

type damagedRange struct {
	start, end uint64 // [start, end)
}

type volScan struct {
	objs     []models.ObjInfo
	validEnd uint64         // end of the last valid needle (volume header end if there are no needles)
	damaged  []damagedRange // skipped regions in the middle of the volume
}

func (stor *Storage) newScanIter(ctx context.Context, rd models.ReadAtCloser, off uint64, volKey uint64) (*needle.Iter, error) {
	opts := []needle.WithOption{
		needle.WithChecksumAlg(crc64.New(crc64.MakeTable(crc64.ISO))),
		needle.WithReadahead(),
		needle.WithStartOffset(off),
	}
	if stor.logger != nil {
		opts = append(opts, needle.WithLogger(stor.logger.With("scanner", stor.volPath(volKey))))
	}
	return needle.NewIter(ctx, rd, opts...)
}

func isScanStop(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, &models.ErrObjValidation{})
}

// scanFrom iterates valid needles from @off and appends them to @res. Returns end of
// the last valid needle (or @off if there is none). Stops on volume end or on the
// first needle with broken structure.
func (stor *Storage) scanFrom(ctx context.Context, rd models.ReadAtCloser, volKey, off uint64, res *volScan) (uint64, error) {
	ctx, cancel := context.WithCancel(ctx) // stops iterator readahead on return
	defer cancel()

	end := off
	it, err := stor.newScanIter(ctx, rd, off, volKey)
	if err != nil {
		if isScanStop(err) {
			return end, nil
		}
		return 0, err
	}
	defer it.Close()

	for {
		h, err := it.Next(ctx)
		if err != nil && !errors.Is(err, &models.ErrObjCSMismatch{}) {
			if isScanStop(err) {
				return end, nil
			}
			return 0, err
		}
		obj := models.ObjInfo{
			Key:      h.Key,
			DataSize: h.DataSize,
			Offset:   it.Offset(),
		}
		obj.Flags.Deleted = needle.FlagsDeleted(h.Flags)
		if err != nil {
			obj.Flags.CsMismatched = true
			if stor.logger != nil {
				stor.logger.Error("needle checksum mismatch", "vol", stor.volPath(volKey), "key", h.Key, "off", obj.Offset)
			}
		}
		res.objs = append(res.objs, obj)
		end = obj.Offset + needle.CalcNeedleSize(h.DataSize)
	}
}

// validNeedleAt reports whether a structurally valid needle with correct checksum starts at @off.
func (stor *Storage) validNeedleAt(ctx context.Context, rd models.ReadAtCloser, volKey, off uint64) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	it, err := stor.newScanIter(ctx, rd, off, volKey)
	if err != nil {
		if isScanStop(err) {
			return false, nil
		}
		return false, err
	}
	defer it.Close()

	_, err = it.Next(ctx)
	if err == nil {
		return true, nil
	}
	if isScanStop(err) || errors.Is(err, &models.ErrObjCSMismatch{}) {
		return false, nil
	}
	return false, err
}

// resync looks for the first valid needle in [@from, @size). @from must be needle aligned.
func (stor *Storage) resync(ctx context.Context, rd models.ReadAtCloser, volKey, from, size uint64) (uint64, bool, error) {
	buf := make([]byte, resyncChunkSize)
	for chunkOff := from; chunkOff < size; chunkOff += resyncChunkSize {
		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		default:
		}
		n, err := rd.ReadAt(buf, int64(chunkOff))
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, false, err
		}
		// chunk size and @from are aligned, so magic of aligned candidate never crosses chunks
		for i := 0; i+8 <= n; i += int(needle.NeedleAlignment) {
			if !needle.IsHeaderMagic(buf[i:]) {
				continue
			}
			cand := chunkOff + uint64(i)
			ok, err := stor.validNeedleAt(ctx, rd, volKey, cand)
			if err != nil {
				return 0, false, err
			}
			if ok {
				return cand, true, nil
			}
		}
	}
	return 0, false, nil
}

// scanVolume scans the whole volume collecting valid needles and skipping damaged regions.
func (stor *Storage) scanVolume(ctx context.Context, v *volume.Volume) (*volScan, error) {
	rd := v.Reader()
	defer rd.Close()
	return stor.scanVolumeWith(ctx, v, rd)
}

// scanVolumeWith is scanVolume reading through @rd (a reader of @v, possibly wrapped).
// Fatal errors of the scanner (recovered panics) are reported.
func (stor *Storage) scanVolumeWith(ctx context.Context, v *volume.Volume, rd models.ReadAtCloser) (*volScan, error) {
	scan, err := stor.scanVolumeUnreported(ctx, v, rd)
	if errors.Is(err, &models.ErrFatal{}) {
		stor.fatal.Report(err)
	}
	return scan, err
}

func (stor *Storage) scanVolumeUnreported(ctx context.Context, v *volume.Volume, rd models.ReadAtCloser) (*volScan, error) {
	volKey := v.Header().Id
	size, _ := v.Size()
	res := &volScan{
		objs:     make([]models.ObjInfo, 0),
		validEnd: uint64(v.HeaderEnd()),
	}

	pos := res.validEnd
	for pos < size {
		end, err := stor.scanFrom(ctx, rd, volKey, pos, res)
		if err != nil {
			return nil, fmt.Errorf("failed to scan volume '%s' from '%d': %w", stor.volPath(volKey), pos, err)
		}
		if end > pos {
			res.validEnd = end
		}
		if end >= size {
			break
		}
		// needle at @end is broken: either damaged region or torn tail
		next, found, err := stor.resync(ctx, rd, volKey, end+needle.NeedleAlignment, size)
		if err != nil {
			return nil, fmt.Errorf("failed to resync volume '%s' after '%d': %w", stor.volPath(volKey), end, err)
		}
		if !found {
			break
		}
		res.damaged = append(res.damaged, damagedRange{start: end, end: next})
		if stor.logger != nil {
			stor.logger.Error("damaged region in volume skipped, objects in it are lost",
				"vol", stor.volPath(volKey), "start", end, "end", next)
		}
		pos = next
	}
	return res, nil
}

// recoverVolume scans the volume opened after restart and truncates its torn tail.
// Returns the scan result so it can be reused for the first ListObjects.
func (stor *Storage) recoverVolume(ctx context.Context, v *volume.Volume) (*volScan, error) {
	scan, err := stor.scanVolume(ctx, v)
	if err != nil {
		return nil, err
	}
	size, _ := v.Size()
	if scan.validEnd < size {
		if stor.logger != nil {
			stor.logger.Warn("truncating unfinished data at volume tail",
				"vol", stor.volPath(v.Header().Id), "validEnd", scan.validEnd, "size", size, "discarded", size-scan.validEnd)
		}
		if err := v.Truncate(scan.validEnd); err != nil {
			return nil, fmt.Errorf("failed to truncate torn tail of volume '%s': %w", stor.volPath(v.Header().Id), err)
		}
		stor.metricsRecoveryDiscarded(v.Header().Id, size-scan.validEnd)
	}
	return scan, nil
}
