package telemetry

import (
	"context"
	"errors"
	"fmt"
)

// generic error types that only wrap a message or another error and say nothing
// about the failure (fmt.Errorf, errors.New, errors.Join)
var genericErrorTypes = map[string]bool{
	"*fmt.wrapError":      true,
	"*fmt.wrapErrors":     true,
	"*errors.errorString": true,
	"*errors.joinError":   true,
}

// ErrorType returns the low cardinality error.type attribute value of @err (see
// SEMCONV.md): the Go type of the outermost error in the chain that is not a
// generic wrapper, e.g. *fs.PathError or *models.ErrObjCSMismatch; the innermost
// type if the chain has only generic errors. Context errors are named explicitly
// because their Go types (*errors.errorString, context.deadlineExceededError)
// say nothing. Returns "" for a nil error.
func ErrorType(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "context.Canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "context.DeadlineExceeded"
	}
	var typ string
	for e := err; e != nil; e = errors.Unwrap(e) {
		typ = fmt.Sprintf("%T", e)
		if !genericErrorTypes[typ] {
			return typ
		}
	}
	return typ
}
