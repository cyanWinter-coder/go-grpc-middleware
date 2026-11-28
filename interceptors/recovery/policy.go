// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package recovery

import (
	"context"
	"runtime"

	grpcMetadata "google.golang.org/grpc/metadata"
)

// PanicPhase identifies where in the RPC lifecycle a panic was observed.
type PanicPhase string

const (
	// PhaseHandler marks a panic raised while the user handler was running.
	PhaseHandler PanicPhase = "handler"
	// PhaseStream marks a panic raised from inside a stream operation (SendMsg, RecvMsg,
	// SetHeader, SendHeader or SetTrailer).
	PhaseStream PanicPhase = "stream"
)

// PanicEvent is the observable record produced whenever a panic invalidates an RPC.
type PanicEvent struct {
	// Phase is the lifecycle phase in which the panic occurred.
	Phase PanicPhase
	// Panic is the recovered panic value.
	Panic any
	// Stack is the captured goroutine stack, when the observer requests it.
	Stack []byte
	// Operation is the stream operation that panicked (empty for handler-level panics).
	Operation string
	// FullMethod is the gRPC full method name, when derivable from the stream context.
	FullMethod string
	// DroppedWrites is the number of late writes rejected after the token was invalidated.
	DroppedWrites int
	// MessagesSent is the number of messages successfully written before the panic.
	MessagesSent uint64
}

// PanicObserver receives structured notifications about recovered panics.
//
// Implementations must not block on the stream and must be safe to call at most once per RPC.
type PanicObserver func(event PanicEvent)

// PanicPolicy decides how an RPC is settled after a panic and owns the commit token together
// with the recovery interceptor.
//
// Recover is invoked exactly once for a panicked RPC, holding the shared token invalidated for
// the panic. The returned error is the single terminal result of the RPC; it can never be
// overwritten by a late handler or stream write because the token is no longer active.
type PanicPolicy interface {
	// Recover settles a panicked RPC. It is called at most once per RPC.
	Recover(ctx context.Context, event PanicEvent) error
}

// PanicPolicyFunc adapts a plain function to a PanicPolicy.
type PanicPolicyFunc func(ctx context.Context, event PanicEvent) error

// Recover implements PanicPolicy.
func (f PanicPolicyFunc) Recover(ctx context.Context, event PanicEvent) error {
	return f(ctx, event)
}

// defaultPanicPolicy preserves the historical interceptor behaviour: panics become a
// PanicError (or the result of the configured RecoveryHandlerFunc) carrying a stack trace.
type defaultPanicPolicy struct {
	recoveryHandler RecoveryHandlerFuncContext
	captureStack    bool
}

func (p *defaultPanicPolicy) Recover(ctx context.Context, event PanicEvent) error {
	if p.recoveryHandler != nil {
		return p.recoveryHandler(ctx, event.Panic)
	}
	if event.Stack == nil {
		event.Stack = captureStack()
	}
	return &PanicError{Panic: event.Panic, Stack: event.Stack}
}

func captureStack() []byte {
	stack := make([]byte, 64<<10)
	return stack[:runtime.Stack(stack, false)]
}

// streamSnapshot is the last known-good local state of a guarded stream.
//
// Headers and trailers are gRPC metadata that the transport merges lazily: after a panic the
// stream rolls its pending metadata back to this snapshot, so a half-applied SetHeader or
// SetTrailer from the panicking call cannot leak into the recovered RPC. Messages already
// handed to the transport cannot be un-sent on the wire, so the snapshot only tracks local
// state; the token guarantees no further messages leave after invalidation.
type streamSnapshot struct {
	header        grpcMetadata.MD
	trailer       grpcMetadata.MD
	msgSent       uint64
	droppedWrites int
}

func cloneMD(md grpcMetadata.MD) grpcMetadata.MD {
	if len(md) == 0 {
		return nil
	}
	return md.Copy()
}
