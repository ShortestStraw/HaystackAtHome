package service

import (
	"HaystackAtHome/internal/ss/fatal"

	"go.opentelemetry.io/otel/metric"
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/ss/service/accumulator"
	"HaystackAtHome/internal/ss/service/allocator"
	"HaystackAtHome/internal/ss/service/otable"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"sync"
	"time"
	"unsafe"
)

const (
	memLimitDefault   = 8 * 1024 * 1024 // 8 GiB in KiB
	memLimitCorrector = 256              // KiB reserved for OTable map overhead
)

type alloc_t int

const (
	ALLOCATOR_UNKNOWN alloc_t = iota
	ALLOCATOR_RR

	ALLOCATOR_DEF = ALLOCATOR_RR
)

// Service implements models.Service. It owns the object index, volume allocator,
// and I/O accumulators; all storage I/O is delegated to models.Storage.
type Service struct {
	stor      models.Storage
	logg      *slog.Logger
	memLimit  uint32 // in KiB
	objsLock  *sync.RWMutex
	objs      *otable.OTable
	uid       uint64
	features  *models.ServiceFeatures
	raccum    *accumulator.Accumulator
	waccum    *accumulator.Accumulator
	oalloc    allocator.Allocator
	oalloct   alloc_t
	volQueues sync.Map            // uint64 -> *volQueue
	pending   map[uint64]uint64   // volKey -> bytes reserved but not yet durable; protected by objsLock
	wg        sync.WaitGroup      // counts writers returned to callers but not yet closed, and running compactions
	sealed    map[uint64]struct{} // volumes closed for new writes (being compacted); protected by objsLock

	compactMu  sync.Mutex         // held by the running CompactVolume, see compaction.go
	compactCfg compactionPolicy   // background compaction policy, zero interval disables it
	bgCancel   context.CancelFunc // stops the background compaction loop
	bgDone     chan struct{}      // closed when the background compaction loop exits

	testBeforeCommit func()       // test hook called by CompactVolume between the copy and the commit

	fatal      *fatal.Reporter    // see package fatal: unrecoverable errors are reported there
	meter      metric.Meter       // nil: global meter provider
	metrics    *serviceMetrics    // see metrics.go
}

type Option func(s *Service)

// WithFatalReporter sets the reporter shared with other SS components. If not set,
// service uses the reporter of storage (if storage exposes it) or creates its own one.
func WithFatalReporter(r *fatal.Reporter) Option {
	return func(s *Service) {
		s.fatal = r
	}
}

// FatalReporter returns reporter used by service.
func (s *Service) FatalReporter() *fatal.Reporter {
	return s.fatal
}

func WithLogger(logg *slog.Logger) Option {
	return func(s *Service) {
		s.logg = logg
	}
}

// WithMemoryLimit sets the in-memory index budget in KiB.
func WithMemoryLimit(memLimit uint32) Option {
	return func(s *Service) {
		s.memLimit = memLimit
	}
}

func WithUID(uid uint64) Option {
	return func(s *Service) {
		s.uid = uid
	}
}

func WithServiceFeatures(features models.ServiceFeatures) Option {
	return func(s *Service) {
		s.features = &models.ServiceFeatures{
			Checksum: features.Checksum,
		}
	}
}

func WithAllocatorRR() Option {
	return func(s *Service) {
		s.oalloct = ALLOCATOR_RR
	}
}

// WithCompaction enables the background compaction loop: every @interval the volume
// with the highest deleted/written ratio is compacted if the ratio is at least
// @threshold and at least @minBytes are deleted in it. Zero @interval disables the loop.
func WithCompaction(interval time.Duration, threshold float64, minBytes uint64) Option {
	return func(s *Service) {
		s.compactCfg = compactionPolicy{
			interval:  interval,
			threshold: threshold,
			minBytes:  minBytes,
		}
	}
}

// New constructs a Service. Call InitObjTable to populate the object index
// before serving requests. WithServiceFeatures is mandatory.
// If WithUID is not provided a random UID is generated.
func New(ctx context.Context, stor models.Storage, opts ...Option) (*Service, error) {
	s := &Service{
		stor:     stor,
		objsLock: &sync.RWMutex{},
		oalloct:  ALLOCATOR_DEF,
		memLimit: memLimitDefault,
		pending:  make(map[uint64]uint64),
		sealed:   make(map[uint64]struct{}),
	}

	for _, opt := range opts {
		opt(s)
	}
	if s.fatal == nil {
		if fr, ok := stor.(interface{ FatalReporter() *fatal.Reporter }); ok && fr.FatalReporter() != nil {
			s.fatal = fr.FatalReporter()
		} else {
			s.fatal = fatal.NewReporter(s.logg)
		}
	}

	s.objs = otable.New()
	if err := s.initMetrics(); err != nil {
		return nil, err
	}

	if s.uid == 0 {
		val, err := rand.Int(rand.Reader, big.NewInt(1<<62))
		if err != nil {
			return nil, fmt.Errorf("failed to generate uid: %v", err)
		}
		s.uid = val.Uint64()
	}

	if err := s.validate(ctx); err != nil {
		return nil, err
	}

	if s.logg != nil {
		s.logg.Info("start service", "uid", s.uid)
	}

	return s, nil
}

func (s *Service) validate(ctx context.Context) error {
	if s.features == nil {
		return models.NewErrInvalidParams("features must be specified with WithServiceFeatures Option")
	}

	if s.memLimit < 1024 {
		return models.NewErrInvalidParams("memLimit must be greater than 1024 KiB")
	}

	if s.stor == nil {
		return models.NewErrInvalidParams("stor must be non-nil")
	}

	if s.stor.Stats(ctx) == nil {
		return models.NewErrInvalidParams("failed to query storage stats as storage test")
	}

	if err := s.compactCfg.validate(); err != nil {
		return err
	}

	return nil
}

// InitObjTable scans storage, rebuilds the object index, and initialises the
// allocator and I/O accumulators. Must be called once before serving requests.
func (s *Service) InitObjTable(ctx context.Context) error {
	s.objsLock.Lock()
	defer s.objsLock.Unlock()

	vols, err := s.stor.ListVolumes(ctx)
	if err != nil {
		return fmt.Errorf("failed to list storage volumes: %v", err)
	}

	for _, vol := range vols {
		objsInfo, err := s.stor.ListObjects(ctx, vol.Key)
		if err != nil {
			return fmt.Errorf("failed to list volume key=%d: %v", vol.Key, err)
		}
		s.objs.AddVolume(vol)
		for _, objInfo := range objsInfo {
			s.objs.AddObj(vol.Key, objInfo)
		}
	}

	s.waccum = accumulator.New(1 * time.Second)
	s.raccum = accumulator.New(1 * time.Second)

	switch s.oalloct {
	case ALLOCATOR_RR:
		s.oalloc = allocator.NewRR(uint64(len(vols)))
	case ALLOCATOR_UNKNOWN:
		return models.NewErrInvalidParams("unknown allocator is specified")
	}

	s.startCompactionLoop()

	return nil
}

func (s *Service) GetServiceInfo(ctx context.Context) (models.ServiceInfo, error) {
	vols, err := s.stor.ListVolumes(ctx)
	if err != nil {
		return models.ServiceInfo{}, fmt.Errorf("failed to list storage volumes: %v", err)
	}

	usage := models.SpaceUsage{}
	for _, vol := range vols {
		usage.Total += vol.Space.Used + vol.Space.Free
		usage.Used += vol.Space.Used
	}

	return models.ServiceInfo{
		UID:      s.uid,
		Space:    usage,
		Features: *s.features,
	}, nil
}

// freeMemSize returns the remaining index budget in KiB (0 if over limit).
func (s *Service) freeMemSize() uint32 {
	usedKiB := s.objs.ObjNum() * uint32(unsafe.Sizeof(otable.OInfo{})) / 1024
	if s.memLimit < usedKiB+memLimitCorrector {
		if s.logg != nil {
			s.logg.Error("no free memory left")
		}
		return 0
	}
	free := s.memLimit - usedKiB - memLimitCorrector
	if free < s.memLimit/10 && s.logg != nil {
		s.logg.Warn("less than 10% of memory limit left", "free_kib", free, "limit_kib", s.memLimit)
	}
	return free
}

func (s *Service) GetObjsMap(ctx context.Context) ([]models.ObjMeta, error) {
	s.objsLock.RLock()
	defer s.objsLock.RUnlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	list := s.objs.List()
	metas := make([]models.ObjMeta, 0, len(list))
	for _, oi := range list {
		if oi.Flags.Deleted {
			continue
		}
		metas = append(metas, models.ObjMeta{
			Key:  oi.Key,
			Size: oi.DataSize,
		})
	}

	if s.logg != nil {
		s.logg.InfoContext(ctx, "GetObjsMap", "num", len(metas))
	}

	return metas, nil
}

func (s *Service) PutObj(ctx context.Context, objKey, dataSize uint64) (io.WriteCloser, error) {
	s.objsLock.Lock()

	if s.oalloc == nil {
		s.objsLock.Unlock()
		return nil, models.NewErrInvalidParams("service not initialized, call InitObjTable first")
	}

	if dataSize == 0 {
		s.objsLock.Unlock()
		return nil, models.NewErrInvalidParams("cannot write object without data")
	}

	// Reject live duplicates; allow re-put of soft-deleted keys.
	if ext, err := s.objs.LookupExt(objKey); err == nil && !ext.Flags.Deleted {
		s.objsLock.Unlock()
		if s.logg != nil {
			s.logg.ErrorContext(ctx, "PutObj object exists", "key", objKey)
		}
		return nil, models.NewErrExists(fmt.Sprintf("object with key=%d already exists", objKey))
	}

	if s.freeMemSize() == 0 {
		s.objsLock.Unlock()
		return nil, models.NewErrNoMem("no memory left for object index")
	}

	// Volumes sealed for compaction take no new writes.
	volKey, ok := s.oalloc.Next(dataSize, s.isSealed)
	if !ok {
		s.objsLock.Unlock()
		if s.logg != nil {
			s.logg.ErrorContext(ctx, "no volume available for write", "sealed", len(s.sealed))
		}
		return nil, models.NewErrNoMem("no volume available for write")
	}

	// Account for in-flight writes when checking free space.
	used := s.objs.CurrentSize(volKey) + s.pending[volKey]
	maxSize := s.objs.MaxSize(volKey)
	if maxSize < used || maxSize-used < dataSize {
		s.objsLock.Unlock()
		if s.logg != nil {
			s.logg.ErrorContext(ctx, "no free space", "vol", volKey, "need", dataSize)
		}
		return nil, models.NewErrNoMem("no free space left")
	}

	// Reserve space and capture ticket before releasing the lock so that ticket
	// order matches PutObj call order (both are serialised by objsLock).
	s.pending[volKey] += dataSize
	vq := s.getVolQueue(volKey)
	ticket := vq.issue()
	s.objsLock.Unlock()

	// Storage writer is created lazily inside the volume turn (see writer.Write),
	// so storage write queue order always matches the ticket order and objsLock
	// critical section stays short.
	s.wg.Add(1)
	return &writer{
		s:      s,
		key:    objKey,
		volKey: volKey,
		size:   dataSize,
		vq:     vq,
		ticket: ticket,
	}, nil
}

func (s *Service) GetObj(ctx context.Context, objKey uint64) (io.ReadCloser, uint64, error) {
	s.objsLock.RLock()
	defer s.objsLock.RUnlock()

	ext, err := s.objs.LookupExt(objKey)
	if err != nil {
		return nil, 0, models.NewErrNotFound(fmt.Sprintf("object with key=%d not found", objKey))
	}
	if ext.Flags.Deleted {
		return nil, 0, models.NewErrNotFound(fmt.Sprintf("object with key=%d is deleted", objKey))
	}

	rc, err := s.stor.GetObjectReader(ext.VolKey, objKey, ext.Off)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get object reader: %v", err)
	}

	return &reader{s: s, rc: rc, volKey: ext.VolKey}, ext.DataSize, nil
}

func (s *Service) DelObj(ctx context.Context, objKey uint64) error {
	s.objsLock.Lock()
	defer s.objsLock.Unlock()

	ext, err := s.objs.LookupExt(objKey)
	if err != nil {
		return models.NewErrNotFound(fmt.Sprintf("object with key=%d not found", objKey))
	}

	if err := s.stor.MarkDeleteObject(ctx, ext.VolKey, objKey, ext.Off); err != nil {
		return fmt.Errorf("failed to mark object deleted in storage: %v", err)
	}

	return s.objs.MarkDeleted(objKey)
}

// isSealed reports whether the volume takes no new writes. Must be called under objsLock.
func (s *Service) isSealed(volKey uint64) bool {
	_, ok := s.sealed[volKey]
	return ok
}

func (s *Service) Stop(ctx context.Context) error {
	// Stop background compaction first: a compaction it started is cancelled and
	// finishes below together with the writers.
	s.stopCompactionLoop()
	s.stopMetrics()

	// Drain all in-flight writers and compactions before the caller shuts down storage.
	done := make(chan struct{})
	s.fatal.Go("service stop wait", func() { s.wg.Wait(); close(done) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

func (s *Service) getVolQueue(volKey uint64) *volQueue {
	if raw, ok := s.volQueues.Load(volKey); ok {
		return raw.(*volQueue)
	}
	actual, _ := s.volQueues.LoadOrStore(volKey, newVolQueue())
	return actual.(*volQueue)
}

// ── writer ────────────────────────────────────────────────────────────────────

type writer struct {
	s       *Service
	fd      models.ObjectWriter // created on the first Write inside the volume turn
	openErr error               // error of storage writer creation
	key     uint64
	volKey  uint64
	size    uint64
	written uint64
	vq      *volQueue
	ticket  uint64
	started bool
}

// Write blocks on the first call until all writers issued before this one on
// the same volume have been closed, then holds the turn for all subsequent
// Write calls until Close.
func (w *writer) Write(b []byte) (int, error) {
	if !w.started {
		w.vq.waitTurn(w.ticket)
		w.started = true
		// Previous writers of this volume are closed, so storage writer gets
		// its storage write turn immediately.
		w.fd, w.openErr = w.s.stor.PutObjectWriter(w.volKey, w.key, w.size)
		if w.openErr != nil {
			w.openErr = fmt.Errorf("failed to get object writer: %w", w.openErr)
		}
	}
	if w.openErr != nil {
		return 0, w.openErr
	}
	n, err := w.fd.Write(b)
	if n > 0 {
		w.written += uint64(n)
		if w.s.waccum != nil {
			w.s.waccum.Account(w.volKey, uint64(n))
		}
	}
	return n, err
}

// Close flushes the write to storage, adds the object to the index (so GetObj
// only sees it after sync), releases the volume queue slot, and signals
// the service WaitGroup. If Write was never called, Close still waits for its
// turn before releasing so the queue always advances correctly.
//
// If the caller did not write all declared bytes (e.g. cancelled RPC) storage
// discards the unfinished object from the volume and Close returns an error;
// the object is not indexed and the key stays reusable.
func (w *writer) Close() error {
	if !w.started {
		w.vq.waitTurn(w.ticket)
	}

	var err error
	switch {
	case w.fd != nil:
		// fd.Close triggers sync. Run without objsLock so concurrent reads
		// are not blocked for the full duration of disk flush.
		err = w.fd.Close()
	case w.openErr != nil:
		err = w.openErr
	default:
		// nothing was written, storage was not involved at all
		err = models.NewErrObjValidation(fmt.Sprintf("object '%d' write aborted: no data written", w.key), 0)
	}

	w.s.objsLock.Lock()
	// Index the object only when all declared bytes were written and flushed.
	if err == nil && w.written == w.size {
		_ = w.s.objs.AddObj(w.volKey, models.ObjInfo{
			Key:      w.key,
			DataSize: w.size,
			Offset:   w.fd.Offset(),
		})
	}
	w.s.pending[w.volKey] -= w.size
	w.s.objsLock.Unlock()

	w.vq.release()
	w.s.wg.Done()
	return err
}

// ── reader ────────────────────────────────────────────────────────────────────

type reader struct {
	s      *Service
	rc     io.ReadCloser
	volKey uint64
}

func (r *reader) Read(b []byte) (int, error) {
	n, err := r.rc.Read(b)
	if n > 0 && r.s.raccum != nil {
		r.s.raccum.Account(r.volKey, uint64(n))
	}
	return n, err
}

func (r *reader) Close() error {
	return r.rc.Close()
}

// ── volQueue ──────────────────────────────────────────────────────────────────

// volQueue enforces FIFO write ordering for a single volume.
//
// Lifecycle per writer:
//  1. issue()    — called at PutObj time; reserves a slot in creation order.
//  2. waitTurn() — called on the first Write (or in Close if Write was skipped);
//                  blocks until all earlier writers have closed.
//  3. release()  — called in Close; advances the counter and wakes the next waiter.
//
// Writers for different volumes are completely independent.
type volQueue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	serving uint64
	issued  uint64
}

func newVolQueue() *volQueue {
	vq := &volQueue{}
	vq.cond = sync.NewCond(&vq.mu)
	return vq
}

// issue returns the next ticket in PutObj call order. Must be called at PutObj
// time so that the ticket sequence matches the allocation sequence.
func (vq *volQueue) issue() uint64 {
	vq.mu.Lock()
	t := vq.issued
	vq.issued++
	vq.mu.Unlock()
	return t
}

// waitTurn blocks until all writers issued before this ticket have called release.
func (vq *volQueue) waitTurn(ticket uint64) {
	vq.mu.Lock()
	for vq.serving != ticket {
		vq.cond.Wait()
	}
	vq.mu.Unlock()
}

// release signals the next waiter that it may proceed.
func (vq *volQueue) release() {
	vq.mu.Lock()
	vq.serving++
	vq.cond.Broadcast()
	vq.mu.Unlock()
}
