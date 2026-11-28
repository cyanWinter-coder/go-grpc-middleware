// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StaleCommitError marks a rejected write that would have moved a request
// backwards or skipped a lifecycle stage, e.g. an old validation result
// arriving after the request was already invoking. Callers can errors.As it to
// distinguish reordering from genuine validation failures.
type StaleCommitError struct {
	RequestID string
	From      State
	To        State
	Seq       uint64
}

func (e *StaleCommitError) Error() string {
	return fmt.Sprintf("coordinated: stale commit seq=%d for request %q: %s -> %s",
		e.Seq, e.RequestID, e.From, e.To)
}

// GRPCStatus makes the error transmissible with a stable gRPC code.
func (e *StaleCommitError) GRPCStatus() *status.Status {
	return status.New(codes.Aborted, e.Error())
}

// ValidationError is the processable result handed back to the caller when
// validation rejects a request. Unlike a plain gRPC status it carries:
//
//   - the retained state at the moment of failure (ValidationFailed),
//   - the previous state the request is left at (Validating/Received),
//   - the commit sequence, so callers can correlate retries,
//   - the underlying cause, exposed via errors.Is/As.
type ValidationError struct {
	RequestID string
	Seq       uint64
	// Cause is the original validation error (already a gRPC InvalidArgument
	// status when produced through the validator package conventions).
	Cause error
}

func (e *ValidationError) Error() string {
	if e.Cause == nil {
		return fmt.Sprintf("coordinated: request %q failed validation at seq=%d", e.RequestID, e.Seq)
	}
	return fmt.Sprintf("coordinated: request %q failed validation at seq=%d: %v", e.RequestID, e.Seq, e.Cause)
}

// Unwrap exposes the underlying validation error to errors.Is/As, including
// the original gRPC status so status.Code keeps returning InvalidArgument.
func (e *ValidationError) Unwrap() error { return e.Cause }

// GRPCStatus preserves the InvalidArgument code of the wrapped cause when one
// is present, and falls back to InvalidArgument otherwise.
func (e *ValidationError) GRPCStatus() *status.Status {
	var grpcErr interface{ GRPCStatus() *status.Status }
	if e.Cause != nil && errors.As(e.Cause, &grpcErr) {
		return grpcErr.GRPCStatus()
	}
	return status.New(codes.InvalidArgument, e.Error())
}

// AsValidationError returns the *ValidationError wrapped in err, if any.
func AsValidationError(err error) (*ValidationError, bool) {
	var ve *ValidationError
	return ve, errors.As(err, &ve)
}
