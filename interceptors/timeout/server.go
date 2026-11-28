// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// callState is the lifecycle state of a single RPC inside the server timeout
// interceptor. State only ever moves forward and every call ends in exactly
// one terminal state.
type callState int32

const (
	// statePending is the only non-terminal state: the call is in flight and no
	// deadline, cancellation or handler result has been committed yet.
	statePending callState = iota
	// stateSucceeded is terminal: the handler committed a successful response.
	stateSucceeded
	// stateFailed is terminal: the handler committed a business error.
	stateFailed
	// stateDeadlineExceeded is terminal: the interceptor deadline fired first.
	stateDeadlineExceeded
	// stateCanceled is terminal: the client/parent context was canceled first.
	stateCanceled
)

// terminal reports whether the state is a final state that must never change.
func (s callState) terminal() bool {
	return s != statePending
}

// outcome is the immutable result recorded at the single commit point of a call.
type outcome struct {
	resp any
	err  error
}

// coordinator serializes every state transition of one RPC around a single
// commit point. Whichever event wins the race between the handler returning,
// the timeout firing and the client going away commits the terminal state; all
// later events (including stale timer callbacks) are rejected.
type coordinator struct {
	done chan struct{}

	mu      sync.Mutex
	state   callState
	timeout time.Duration
	result  *outcome
}

func newCoordinator(timeout time.Duration) *coordinator {
	return &coordinator{
		state:   statePending,
		timeout: timeout,
		done:    make(chan struct{}),
	}
}

// State returns the current lifecycle state.
func (c *coordinator) State() callState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// start creates the single context that carries the deadline and watches it for
// the terminal event. The returned context is the one handed to the handler and
// every inner interceptor, so deadline -> context -> cancellation propagate
// through one channel only. The returned cancel function is safe to call
// repeatedly and must be deferred by the caller. A non-positive timeout skips
// the deadline and leaves parent cancellation as the only trigger.
func (c *coordinator) start(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	if c.timeout > 0 {
		var timerCancel context.CancelFunc
		ctx, timerCancel = context.WithTimeout(ctx, c.timeout)
		cancel = timerCancel
	}

	// Watch the derived context rather than the parent: it fires on deadline,
	// transport cancellation and, when wired through a Manager, on shutdown.
	// The watcher maps that single event onto the matching terminal state
	// instead of letting handler and transport race each other independently.
	go func() {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				c.commitDeadlineExceeded()
			} else {
				c.commitCanceled(ctx.Err())
			}
		case <-c.done:
		}
	}()

	return ctx, sync.OnceFunc(cancel)
}

// commit is the single commit point. It transitions the call from pending to
// the given terminal state exactly once; every further invocation is a no-op
// and returns false so stale callbacks cannot mutate an already decided call.
func (c *coordinator) commit(next callState, o *outcome) (*outcome, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state.terminal() {
		return c.result, false
	}
	c.state = next
	c.result = o
	close(c.done)
	return o, true
}

// commitHandler maps a finished handler call onto its terminal state. A handler
// that returns a context error loses to whatever the context already decided.
func (c *coordinator) commitHandler(resp any, err error) (*outcome, bool) {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return c.commitDeadlineExceeded()
		}
		if errors.Is(err, context.Canceled) {
			return c.commitCanceled(err)
		}
		return c.commit(stateFailed, &outcome{err: err})
	}
	return c.commit(stateSucceeded, &outcome{resp: resp})
}

// commitDeadlineExceeded wins the call for the interceptor deadline. A client
// cancel that arrives after the server deadline is rejected here because the
// deadline state is already terminal.
func (c *coordinator) commitDeadlineExceeded() (*outcome, bool) {
	return c.commit(stateDeadlineExceeded, &outcome{
		err: status.Error(codes.DeadlineExceeded, "grpc_timeout: call timeout exceeded"),
	})
}

// commitCanceled wins the call for client/parent cancellation, unless a
// deadline has already committed the terminal state.
func (c *coordinator) commitCanceled(cause error) (*outcome, bool) {
	if cause == nil {
		cause = context.Canceled
	}
	return c.commit(stateCanceled, &outcome{
		err: status.Error(codes.Canceled, cause.Error()),
	})
}

// Result blocks until the terminal state is committed and returns it. It always
// returns the most recent usable result: duplicate waiters observe the same
// committed outcome instead of racing for it.
func (c *coordinator) Result() *outcome {
	<-c.done
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.result
}

// Done is closed once the terminal state is committed.
func (c *coordinator) Done() <-chan struct{} {
	return c.done
}

// resultOf converts a committed outcome into an interceptor return pair. A nil
// response is normal for failed calls; the gRPC error always comes from the
// committed state so stale results cannot change it afterwards.
func resultOf(o *outcome) (any, error) {
	if o == nil {
		return nil, status.Error(codes.Unknown, "grpc_timeout: call finished without a result")
	}
	return o.resp, o.err
}

// UnaryServerInterceptor returns a unary server interceptor that bounds every
// request with timeout. The timeout, the client connection and the handler all
// converge on one commit point, so a call has a single explicit terminal state.
//
// A zero timeout means no interceptor-managed deadline; the parent context
// still drives cancellation. The existing client interceptor and all gRPC error
// codes are left untouched.
func UnaryServerInterceptor(timeout time.Duration) grpc.UnaryServerInterceptor {
	return UnaryServerInterceptorWithManager(nil, timeout)
}

// UnaryServerInterceptorWithManager is UnaryServerInterceptor with an explicit
// lifecycle Manager. A nil manager keeps per-call semantics without caching.
func UnaryServerInterceptorWithManager(m *Manager, timeout time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if m != nil {
			return m.runUnary(ctx, req, info, handler, timeout)
		}
		return runUnary(ctx, req, handler, timeout)
	}
}

func runUnary(ctx context.Context, req any, handler grpc.UnaryHandler, timeout time.Duration) (any, error) {
	c := newCoordinator(timeout)
	callCtx, cancel := c.start(ctx)
	defer cancel()

	resp, err := handler(callCtx, req)
	o, _ := c.commitHandler(resp, err)
	return resultOf(o)
}

// StreamServerInterceptor returns a stream server interceptor that bounds the
// stream lifetime with timeout. The same commit point rules as the unary
// interceptor apply.
func StreamServerInterceptor(timeout time.Duration) grpc.StreamServerInterceptor {
	return StreamServerInterceptorWithManager(nil, timeout)
}

// StreamServerInterceptorWithManager is StreamServerInterceptor with an explicit
// lifecycle Manager. A nil manager keeps per-call semantics without caching.
func StreamServerInterceptorWithManager(m *Manager, timeout time.Duration) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if m != nil {
			return m.runStream(srv, ss, info, handler, timeout)
		}
		return runStream(srv, ss, handler, timeout)
	}
}

func runStream(srv any, ss grpc.ServerStream, handler grpc.StreamHandler, timeout time.Duration) error {
	c := newCoordinator(timeout)
	ctx, cancel := c.start(ss.Context())
	defer cancel()

	err := handler(srv, &timeoutServerStream{ServerStream: ss, ctx: ctx})
	o, _ := c.commitHandler(nil, err)
	_, err = resultOf(o)
	return err
}

// timeoutServerStream exposes the timeout-bounded context to the wrapped
// stream while delegating every other method unchanged.
type timeoutServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *timeoutServerStream) Context() context.Context {
	return s.ctx
}
