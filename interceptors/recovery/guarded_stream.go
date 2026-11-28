// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package recovery

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcMetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ErrStreamInvalidated is returned by stream operations attempted after a panic has settled
// the RPC. It is never sent to the client: the committed recovery error is the RPC result.
var ErrStreamInvalidated = status.Error(codes.Internal, "grpc_recovery: stream invalidated by panic")

// streamPanic re-raises a recovered stream panic after the guard rolled back its snapshot and
// settled the RPC. It unwinds the user handler so the whole call terminates; the interceptor's
// deferred recovery catches it and returns the already committed error without settling twice.
type streamPanic struct {
	operation string
	recovered any
}

// committedError returns the terminal error produced by the panic policy.
func (s streamPanic) committedError() error {
	if err, ok := s.recovered.(error); ok {
		return err
	}
	return ErrStreamInvalidated
}

// guardedServerStream wraps a grpc.ServerStream so that every operation is gated by the shared
// commit token. It keeps a snapshot of the last known-good local stream state and rolls back to
// it after a panic, so a panicking stream call cannot leave half-applied metadata behind.
//
// Once the token is invalidated all further operations are rejected without touching the
// underlying stream: late writes from goroutines that outlive the handler can never publish a
// second result.
type guardedServerStream struct {
	grpc.ServerStream

	token      *commitToken
	policy     PanicPolicy
	fullMethod string

	mu         sync.Mutex
	header     grpcMetadata.MD // pending metadata, not yet flushed via SendHeader
	trailer    grpcMetadata.MD
	snap       streamSnapshot
	settled    bool
	settledErr error
}

func newGuardedServerStream(stream grpc.ServerStream, token *commitToken, policy PanicPolicy, fullMethod string) *guardedServerStream {
	return &guardedServerStream{
		ServerStream: stream,
		token:        token,
		policy:       policy,
		fullMethod:   fullMethod,
	}
}

// withWrite runs a stream-mutating operation under the token. A panic inside the operation
// rolls the stream back to its last known-good snapshot, settles the RPC exactly once and then
// re-raises so the handler unwinds instead of continuing on a poisoned stream.
func (g *guardedServerStream) withWrite(operation string, fn func() error) error {
	g.token.lock()
	defer g.token.unlock()
	if !g.token.Active() {
		g.noteDroppedWrite()
		return ErrStreamInvalidated
	}
	err, panicked := g.runGuarded(operation, fn)
	if panicked {
		// The RPC is already settled; unwind the handler carrying the committed error.
		panic(streamPanic{operation: operation, recovered: g.policyError()})
	}
	return err
}

// runGuarded executes fn once, recovering stream-level panics. It reports whether a panic
// occurred. The caller must hold the token lock, which serializes writes against handler-level
// recovery.
func (g *guardedServerStream) runGuarded(operation string, fn func() error) (err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			g.rollback()
			g.settle(PhaseStream, operation, r)
			panicked = true
		}
	}()
	return fn(), false
}

func (g *guardedServerStream) SetHeader(md grpcMetadata.MD) error {
	return g.withWrite("SetHeader", func() error {
		if err := g.ServerStream.SetHeader(md); err != nil {
			return err
		}
		g.header = grpcMetadata.Join(g.header, md)
		g.checkpoint()
		return nil
	})
}

func (g *guardedServerStream) SendHeader(md grpcMetadata.MD) error {
	return g.withWrite("SendHeader", func() error {
		if err := g.ServerStream.SendHeader(md); err != nil {
			return err
		}
		g.header = nil
		g.checkpoint()
		return nil
	})
}

func (g *guardedServerStream) SetTrailer(md grpcMetadata.MD) {
	_ = g.withWrite("SetTrailer", func() error {
		g.ServerStream.SetTrailer(md)
		g.trailer = grpcMetadata.Join(g.trailer, md)
		g.checkpoint()
		return nil
	})
}

func (g *guardedServerStream) SendMsg(m any) error {
	return g.withWrite("SendMsg", func() error {
		if err := g.ServerStream.SendMsg(m); err != nil {
			return err
		}
		g.snap.msgSent++
		g.checkpoint()
		return nil
	})
}

// RecvMsg is not a write, but a panic while receiving must settle the RPC the same way.
func (g *guardedServerStream) RecvMsg(m any) error {
	return g.withWrite("RecvMsg", func() error {
		return g.ServerStream.RecvMsg(m)
	})
}

// Context is a read-only pass-through and stays available after invalidation so user code that
// only inspects the context keeps working while writes are refused.
func (g *guardedServerStream) Context() context.Context {
	return g.ServerStream.Context()
}

// checkpoint stores the current local state as the last known-good snapshot. The caller holds
// the token lock, and the operation has already succeeded on the underlying stream.
func (g *guardedServerStream) checkpoint() {
	g.mu.Lock()
	g.snap.header = cloneMD(g.header)
	g.snap.trailer = cloneMD(g.trailer)
	g.mu.Unlock()
}

// rollback restores the pending metadata to the last known-good snapshot after a panic.
func (g *guardedServerStream) rollback() {
	g.mu.Lock()
	g.header = cloneMD(g.snap.header)
	g.trailer = cloneMD(g.snap.trailer)
	g.mu.Unlock()
}

// settle invalidates the token and runs the panic policy exactly once. Both stream-level and
// handler-level recovery funnel through here, so the single terminal result is committed once.
func (g *guardedServerStream) settle(phase PanicPhase, operation string, p any) error {
	g.mu.Lock()
	if g.settled {
		err := g.settledErr
		g.mu.Unlock()
		return err
	}
	g.settled = true
	dropped := g.snap.droppedWrites
	msgSent := g.snap.msgSent
	g.mu.Unlock()

	// Reserve the single settlement on the token first; the policy and its observer must run
	// exactly once even if an outer recovery races us.
	g.token.claimSettlement()
	event := PanicEvent{
		Phase:         phase,
		Panic:         p,
		Stack:         captureStack(),
		Operation:     operation,
		FullMethod:    g.fullMethod,
		DroppedWrites: dropped,
		MessagesSent:  msgSent,
	}
	err := g.policy.Recover(g.ServerStream.Context(), event)
	g.token.resolve(err)
	g.mu.Lock()
	g.settledErr = err
	g.mu.Unlock()
	return err
}

// settleHandler is used when the user handler itself panics outside a stream operation.
func (g *guardedServerStream) settleHandler(p any) error {
	return g.settle(PhaseHandler, "", p)
}

func (g *guardedServerStream) policyError() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.settledErr
}

func (g *guardedServerStream) noteDroppedWrite() {
	g.mu.Lock()
	g.snap.droppedWrites++
	g.mu.Unlock()
}
