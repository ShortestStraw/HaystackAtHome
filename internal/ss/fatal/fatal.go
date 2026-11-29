/*
Package fatal handles errors after which SS cannot continue to work.

SS code never panics on purpose. When a component meets an error it cannot
recover from (on-disk state unknown after a failed truncate or directory sync,
broken volume invariant, in-memory index out of sync with volume files, ...)
it reports it to the Reporter shared by all components. Panics in request
handlers and background goroutines are recovered and reported the same way:
a panic may leave locks or data half updated.

A reported fatal error makes the process exit: the app shuts down gracefully
if it can and exits with non-zero code, and exits immediately if graceful
shutdown does not finish in time (see app.Run). On-disk damage left behind
(for example an unfinished needle at volume tail) is repaired by volume
recovery on the next start.
*/
package fatal

import (
	"HaystackAtHome/internal/ss/models"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
)

type Reporter struct {
	logger *slog.Logger
	once   sync.Once
	mu     sync.Mutex
	err    error
	done   chan struct{}
}

func NewReporter(logger *slog.Logger) *Reporter {
	return &Reporter{
		logger: logger,
		done:   make(chan struct{}),
	}
}

// Report records @err as fatal and requests the process exit (closes Done).
// Only the first fatal error is kept, the following ones are only logged.
// Safe to call concurrently and on nil Reporter, never panics.
func (r *Reporter) Report(err error) {
	if r == nil || err == nil {
		return
	}
	err = models.NewErrFatal(err)
	if r.logger != nil {
		r.logger.Error("FATAL: storage service cannot continue and will exit", "err", err)
	}
	r.once.Do(func() {
		r.mu.Lock()
		r.err = err
		r.mu.Unlock()
		close(r.done)
	})
}

// Done is closed after the first fatal error.
func (r *Reporter) Done() <-chan struct{} {
	return r.done
}

// Err returns the first fatal error or nil.
func (r *Reporter) Err() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// Recover must be deferred directly. It reports a panic as fatal error and
// stores it into @errp (if not nil) so the caller can return it.
func (r *Reporter) Recover(where string, errp *error) {
	v := recover()
	if v == nil {
		return
	}
	err := models.NewErrFatal(fmt.Errorf("panic in %s: %v\n%s", where, v, debug.Stack()))
	r.Report(err)
	if errp != nil {
		*errp = err
	}
}

// Go runs @fn in a new goroutine, reporting its panic as fatal error.
func (r *Reporter) Go(where string, fn func()) {
	go func() {
		defer r.Recover(where, nil)
		fn()
	}()
}
