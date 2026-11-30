package service

import (
	"errors"
	"HaystackAtHome/internal/ss/models"
	"context"
	"fmt"
	"time"
)

/*
	Volume compaction orchestration.

	Storage does the file rewrite (see storage/compaction.go); the service keeps its
	object index consistent with it and makes sure nothing is written to the volume
	meanwhile:
	  1. seal: the allocator stops choosing the volume, so no new writer is issued for it;
	  2. drain: a compactor ticket in the volume write queue waits until every writer
	     issued before it has closed. Sealing guarantees there is no later one. The
	     ticket is held until the compaction is over;
	  3. snapshot: live objects of the volume as the index sees them. Deletes keep
	     running during the copy, they are reconciled at commit;
	  4. copy: storage copies live needles. Reads and deletes are served meanwhile;
	  5. commit under the index write lock: storage marks objects deleted during the
	     copy, swaps the volume file, and the index is rebuilt with the new offsets.
	     Between these two steps nobody can observe the index, so readers see either
	     old offsets on the old file or new offsets on the new file;
	  6. unseal and release the ticket, writes resume on the compacted volume.

	One compaction at a time per service keeps the io impact bounded.
*/

const (
	compactThresholdDefault = 0.3
)

// compactionPolicy drives the background compaction loop, see WithCompaction.
type compactionPolicy struct {
	interval  time.Duration
	threshold float64
	minBytes  uint64
}

func (p compactionPolicy) validate() error {
	if p.interval < 0 {
		return models.NewErrInvalidParams("compaction interval must not be negative")
	}
	if p.threshold < 0 || p.threshold > 1 {
		return models.NewErrInvalidParams("compaction threshold must be in [0, 1]")
	}
	return nil
}

// CompactVolume reclaims space of deleted objects of volume @volKey, see package
// comment in this file. Returns ErrExists if another compaction is running.
func (s *Service) CompactVolume(ctx context.Context, volKey uint64) error {
	start := time.Now()
	before := s.volumeUsed(ctx, volKey)
	err := s.compactVolume(ctx, volKey)
	// precondition rejections are not compaction runs
	if errors.Is(err, &models.ErrExists{}) || errors.Is(err, &models.ErrNotFound{}) || errors.Is(err, &models.ErrInvalidParams{}) {
		return err
	}
	var reclaimed uint64
	if after := s.volumeUsed(ctx, volKey); err == nil && after < before {
		reclaimed = before - after
	}
	s.recordCompaction(ctx, volKey, start, reclaimed, err)
	return err
}

// volumeUsed returns used bytes of a volume, 0 if unknown.
func (s *Service) volumeUsed(ctx context.Context, volKey uint64) uint64 {
	vols, err := s.stor.ListVolumes(ctx)
	if err != nil {
		return 0
	}
	for _, v := range vols {
		if v.Key == volKey {
			return v.Space.Used
		}
	}
	return 0
}

func (s *Service) compactVolume(ctx context.Context, volKey uint64) error {
	if !s.compactMu.TryLock() {
		return models.NewErrExists("another compaction is in progress")
	}
	defer s.compactMu.Unlock()
	// Stop waits for a running compaction like for a writer
	s.wg.Add(1)
	defer s.wg.Done()

	// 1. seal the volume and take a place in its write queue after all issued writers
	s.objsLock.Lock()
	if s.oalloc == nil {
		s.objsLock.Unlock()
		return models.NewErrInvalidParams("service not initialized, call InitObjTable first")
	}
	if !s.objs.HasVolume(volKey) {
		s.objsLock.Unlock()
		return models.NewErrNotFound(fmt.Sprintf("volume with key=%d not found", volKey))
	}
	if s.isSealed(volKey) {
		s.objsLock.Unlock()
		return models.NewErrExists(fmt.Sprintf("volume with key=%d is already sealed", volKey))
	}
	s.sealed[volKey] = struct{}{}
	vq := s.getVolQueue(volKey)
	ticket := vq.issue()
	s.objsLock.Unlock()

	unseal := func() {
		s.objsLock.Lock()
		delete(s.sealed, volKey)
		s.objsLock.Unlock()
	}

	if s.logg != nil {
		s.logg.Info("compaction started", "vol", volKey)
	}

	// 2. drain: wait until writers issued before the ticket have closed
	turn := make(chan struct{})
	s.fatal.Go("compaction drain wait", func() {
		vq.waitTurn(ticket)
		close(turn)
	})
	select {
	case <-ctx.Done():
		// the ticket must still be released in queue order, do it when it comes
		s.fatal.Go("compaction ticket release", func() {
			<-turn
			vq.release()
		})
		unseal()
		return ctx.Err()
	case <-turn:
	}
	defer func() {
		unseal()
		vq.release()
	}()

	// 3. snapshot of live objects: deleted ones are not worth copying
	s.objsLock.RLock()
	live := s.objs.LiveOffsets(volKey)
	s.objsLock.RUnlock()
	isLive := func(o models.ObjInfo) bool {
		off, ok := live[o.Key]
		return ok && off == o.Offset
	}

	// 4. copy, no service locks held: reads and deletes keep going
	c, err := s.stor.BeginCompaction(ctx, volKey, isLive)
	if err != nil {
		if s.logg != nil {
			s.logg.Error("compaction copy failed", "vol", volKey, "err", err)
		}
		return fmt.Errorf("failed to compact volume %d: %w", volKey, err)
	}

	if s.testBeforeCommit != nil {
		s.testBeforeCommit()
	}

	// 5. commit: index and volume file are swapped in one critical section
	s.objsLock.Lock()
	isStillLive := func(r models.Relocation) bool {
		ext, err := s.objs.LookupExt(r.Key)
		return err == nil && ext.VolKey == volKey && ext.Off == r.OldOff && !ext.Flags.Deleted
	}
	if err := c.Commit(ctx, isStillLive); err != nil {
		s.objsLock.Unlock()
		_ = c.Abort()
		if s.logg != nil {
			s.logg.Error("compaction commit failed", "vol", volKey, "err", err)
		}
		return fmt.Errorf("failed to commit compaction of volume %d: %w", volKey, err)
	}
	relocs := c.Relocations()
	err = s.objs.ReplaceVolume(volKey, relocs, isStillLive)
	deletedSize := s.objs.DeletedSize(volKey)
	s.objsLock.Unlock()
	if err != nil {
		// the volume file is already replaced and the index does not match it: service
		// cannot continue, the index is rebuilt from volume files on restart
		err = models.NewErrFatal(fmt.Errorf("index update failed after compaction of volume %d replaced its file: %w", volKey, err))
		s.fatal.Report(err)
		return err
	}

	if s.logg != nil {
		s.logg.Info("compaction finished", "vol", volKey, "objects", len(relocs), "deletedSize", deletedSize)
	}
	return nil
}

// ── background policy ─────────────────────────────────────────────────────────

// startCompactionLoop runs the policy loop if it is enabled. Called once from InitObjTable.
func (s *Service) startCompactionLoop() {
	if s.compactCfg.interval == 0 || s.bgDone != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.bgCancel = cancel
	s.bgDone = make(chan struct{})
	s.fatal.Go("background compaction loop", func() { s.compactionLoop(ctx) })
	if s.logg != nil {
		s.logg.Info("background compaction enabled", "interval", s.compactCfg.interval,
			"threshold", s.compactCfg.threshold, "minBytes", s.compactCfg.minBytes)
	}
}

// stopCompactionLoop cancels the policy loop and the compaction it may be running, and waits for the loop.
func (s *Service) stopCompactionLoop() {
	if s.bgCancel == nil {
		return
	}
	s.bgCancel()
	<-s.bgDone
}

func (s *Service) compactionLoop(ctx context.Context) {
	defer close(s.bgDone)
	ticker := time.NewTicker(s.compactCfg.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		volKey, ok := s.pickCompactionCandidate()
		if !ok {
			continue
		}
		if err := s.CompactVolume(ctx, volKey); err != nil && s.logg != nil {
			s.logg.Error("background compaction failed", "vol", volKey, "err", err)
		}
	}
}

// pickCompactionCandidate chooses the volume with the highest deleted/written ratio
// among those matching the policy thresholds.
func (s *Service) pickCompactionCandidate() (uint64, bool) {
	s.objsLock.RLock()
	defer s.objsLock.RUnlock()

	var (
		best      uint64
		bestRatio float64
		found     bool
	)
	for _, volKey := range s.objs.VolumeKeys() {
		if s.isSealed(volKey) {
			continue
		}
		cur := s.objs.CurrentSize(volKey)
		del := s.objs.DeletedSize(volKey)
		if cur == 0 || del < s.compactCfg.minBytes {
			continue
		}
		ratio := float64(del) / float64(cur)
		if ratio < s.compactCfg.threshold {
			continue
		}
		if !found || ratio > bestRatio {
			best, bestRatio, found = volKey, ratio, true
		}
	}
	return best, found
}
