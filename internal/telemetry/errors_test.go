package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"
)

func TestErrorType(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pathErr := &fs.PathError{Op: "write", Path: "vol_0", Err: errors.New("disk is on fire")}
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, ""},
		{"plain", errors.New("boom"), "*errors.errorString"},
		{"plain wrapped", fmt.Errorf("failed: %w", errors.New("boom")), "*errors.errorString"},
		{"typed", pathErr, "*fs.PathError"},
		{"typed wrapping errno", &fs.PathError{Op: "write", Path: "vol_0", Err: syscall.ENOSPC}, "*fs.PathError"},
		{"wrapped once", fmt.Errorf("failed: %w", pathErr), "*fs.PathError"},
		{"wrapped twice", fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", pathErr)), "*fs.PathError"},
		{"joined", errors.Join(errors.New("a"), errors.New("b")), "*errors.joinError"},
		{"cancelled", ctx.Err(), "context.Canceled"},
		{"cancelled wrapped", fmt.Errorf("copy: %w", ctx.Err()), "context.Canceled"},
		{"deadline", context.DeadlineExceeded, "context.DeadlineExceeded"},
	} {
		if got := ErrorType(c.err); got != c.want {
			t.Errorf("%s: ErrorType(%v) = %q, want %q", c.name, c.err, got, c.want)
		}
	}
}
