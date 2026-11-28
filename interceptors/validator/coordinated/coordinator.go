// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

// Package coordinated wraps the validator interceptor pipeline with a
// retry-aware request coordinator.
//
// A request flows through the fixed lifecycle Received -> Validating ->
// Invoking -> Succeeded. Every stage change is appended as an immutable
// Commit carrying a monotonically increasing, coordinator-wide sequence
// number. Both the validator interceptor and the validator options observe the
// same ordered commit stream: a result that would move a request backwards
// (e.g. an old validation outcome arriving after cancellation) is rejected
// with a *StaleCommitError and never applied.
//
// Validation failures are terminal but do not destroy history: the retained
// commits let the caller inspect the last good state, and the returned
// *ValidationError wraps the original gRPC status so existing InvalidArgument
// handling keeps working. Concurrent executions of the same request ID are
// deduplicated (single-flight) and share one completion notification.
package coordinated

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// defaultShutdownTimeout bounds how long Close waits for in-flight handler
// goroutines before giving up.
const defaultShutdownTimeout = 10 * time.Second

// Commit is one immutable lifecycle transition.
type Commit struct {
	// Seq is the coordinator-wide monotonic sequence number, assigned at
	// commit time. Later commits always have a larger Seq.
	Seq uint64
	// RequestID identifies the request this commit belongs to.
	RequestID string
	// Attempt is the 1-based execution attempt; retries of the same request
	// increment it.
	Attempt int
	// State is the state entered by this commit.
	State State
	// Err carries the failure cause for terminal error states, otherwise nil.
	Err error
}

// Options configures a Coordinator.
type Options struct {
	// commitObservers are invoked once per accepted commit in Seq order. The
	// validator interceptor and validator options register here and therefore
	// see identical ordering. Callbacks must not block for long.
	commitObservers []func(Commit)
	// OnComplete, when set, is invoked once per terminal commit, including the
	// terminal commit produced by each retry attempt.
	OnComplete func(Commit)
	// ShutdownTimeout bounds Close. Zero means defaultShutdownTimeout.
	ShutdownTimeout time.Duration
}

// Option customizes a Coordinator.
type Option func(*Options)

// WithCommitObserver registers an observer receiving every accepted commit in
// order. Multiple observers are invoked in registration order, each seeing the
// same sequence.
func WithCommitObserver(fn func(Commit)) Option {
	return func(o *Options) {
		o.commitObservers = append(o.commitObservers, fn)
	}
}

// WithCompleteObserver registers the terminal completion observer. It fires
// once per terminal commit (once per attempt when retried).
func WithCompleteObserver(fn func(Commit)) Option {
	return func(o *Options) {
		o.OnComplete = fn
	}
}

// WithShutdownTimeout bounds how long Close waits for in-flight work.
func WithShutdownTimeout(d time.Duration) Option {
	return func(o *Options) {
		o.ShutdownTimeout = d
	}
}

// Stats is a point-in-time snapshot of coordinator counters, useful in tests
// and diagnostics.
type Stats struct {
	Requests       int
	InFlight       int
	Succeeded      int
	Failed         int
	ValidationFail int
	Canceled       int
	StaleRejected  uint64
}

// Coordinator deduplicates and tracks request executions. It is safe for
// concurrent use. The zero value is not usable; construct one with New.
type Coordinator struct {
	opts Options

	mu        sync.Mutex
	seq       uint64
	requests  map[string]*requestEntry
	closed    bool
	closeCh   chan struct{}
	closeOnce sync.Once

	// wg tracks handler goroutines so Close can bound their drain time.
	wg sync.WaitGroup

	statsMu       sync.Mutex
	staleRejected uint64
}

// requestEntry holds the per-request state machine and its commit history.
// At most one goroutine at a time drives the pipeline for a given entry; all
// other callers wait for the terminal commit.
type requestEntry struct {
	id string

	mu       sync.Mutex
	state    State
	attempt  int
	inflight bool
	commits  []Commit
	// result holds the shared terminal outcome, returned to single-flight
	// waiters and idempotent replays.
	result *terminalResult
	// doneCh is closed when the driving attempt reaches a terminal state.
	doneCh chan struct{}
}

type terminalResult struct {
	resp any
	err  error
}

// New creates a Coordinator.
func New(opts ...Option) *Coordinator {
	o := Options{ShutdownTimeout: defaultShutdownTimeout}
	for _, opt := range opts {
		opt(&o)
	}
	return &Coordinator{
		opts:     o,
		requests: make(map[string]*requestEntry),
		closeCh:  make(chan struct{}),
	}
}

// ValidateFunc validates a request. A non-nil error means validation failed.
type ValidateFunc func(ctx context.Context, req any) error

// InvokeFunc runs the handler after validation succeeded.
type InvokeFunc func(ctx context.Context, req any) (any, error)

// Execute runs the receive -> validate -> invoke pipeline for the request
// identified by id.
//
// Semantics:
//   - The first call drives the pipeline and records every commit.
//   - Concurrent calls with the same id join the in-flight attempt and receive
//     its result without triggering validation, the handler or completion
//     notifications a second time.
//   - After a transient handler failure the caller may retry via Retry; the
//     pipeline restarts from Received with a new attempt while old commits
//     remain in the history. Success, validation failure and cancellation are
//     final: further Execute calls replay the retained result.
//   - Cancellation (ctx) or coordinator Close ends scheduling immediately;
//     already-running handlers are awaited by Close up to the shutdown timeout.
func (c *Coordinator) Execute(ctx context.Context, id string, req any, validate ValidateFunc, invoke InvokeFunc) (any, error) {
	entry, err := c.register(id)
	if err != nil {
		return nil, err
	}

	entry.mu.Lock()
	switch {
	case entry.result != nil:
		// Terminal already: replay the retained outcome. Validation failures
		// keep being returned as the same processable *ValidationError.
		res := entry.result
		entry.mu.Unlock()
		return res.resp, res.err
	case entry.inflight:
		doneCh := entry.doneCh
		entry.mu.Unlock()
		// Single-flight: wait for the driving attempt without any side effect.
		select {
		case <-doneCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.closeCh:
			return nil, c.shutdownErr()
		}
		entry.mu.Lock()
		res := entry.result
		entry.mu.Unlock()
		if res == nil {
			// Only reachable if Close canceled the driving attempt without a
			// recorded result; report cancellation instead of a silent zero.
			return nil, context.Canceled
		}
		return res.resp, res.err
	default:
		entry.inflight = true
		entry.attempt++
		entry.doneCh = make(chan struct{})
		entry.mu.Unlock()
	}

	return c.run(ctx, entry, req, validate, invoke)
}

// Retry re-enters the pipeline for a request whose last attempt failed
// transiently. It returns an error without side effects when the request is
// unknown, still in flight, or ended in a final state (success, validation
// failure or cancellation). The full commit history — including the failed
// attempt — is retained and the new attempt starts again from Received.
func (c *Coordinator) Retry(ctx context.Context, id string, req any, validate ValidateFunc, invoke InvokeFunc) (any, error) {
	c.mu.Lock()
	entry, ok := c.requests[id]
	c.mu.Unlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "coordinated: unknown request %q", id)
	}

	entry.mu.Lock()
	if entry.inflight {
		entry.mu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "coordinated: request %q is still in flight", id)
	}
	if entry.result == nil {
		entry.mu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "coordinated: request %q has no completed attempt", id)
	}
	if entry.state != StateFailed {
		// Success, validation failure and cancellation are final.
		res := entry.result
		entry.mu.Unlock()
		return res.resp, res.err
	}
	// Re-arm: keep history and attempt numbering, clear only the transient
	// terminal outcome so the lifecycle restarts from Received.
	entry.result = nil
	entry.inflight = true
	entry.attempt++
	entry.doneCh = make(chan struct{})
	entry.mu.Unlock()

	return c.run(ctx, entry, req, validate, invoke)
}

// register looks up or creates the entry, rejecting work after shutdown.
func (c *Coordinator) register(id string) (*requestEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, c.shutdownErr()
	}
	e, ok := c.requests[id]
	if !ok {
		e = &requestEntry{id: id, state: StateUnknown, doneCh: make(chan struct{})}
		c.requests[id] = e
	}
	return e, nil
}

func (c *Coordinator) shutdownErr() error {
	return status.Error(codes.Unavailable, "coordinated: coordinator is shutting down")
}

// run drives one attempt through the full lifecycle. It is the only writer of
// the entry, which is what guarantees observers see commits in order. On
// retry the entry is re-armed in StateFailed and run() restarts at Received.
func (c *Coordinator) run(ctx context.Context, e *requestEntry, req any, validate ValidateFunc, invoke InvokeFunc) (any, error) {
	finish := func(res terminalResult) (any, error) {
		e.mu.Lock()
		e.inflight = false
		e.result = &res
		close(e.doneCh)
		e.mu.Unlock()
		return res.resp, res.err
	}
	canceled := func(cause error) (any, error) {
		// If a terminal state raced ahead, commit rejects the transition
		// (and counts it) without mutating the retained outcome.
		_ = c.commit(e, StateCanceled, cause)
		return finish(terminalResult{err: cause})
	}
	staleOut := func(err error) (any, error) {
		return finish(terminalResult{err: err})
	}

	// Stage 1: receive. Retries are re-armed in StateFailed, whose only legal
	// successor is Received, so the same code restarts the lifecycle cleanly.
	if err := c.commit(e, StateReceived, nil); err != nil {
		return staleOut(err)
	}
	if err := ctx.Err(); err != nil {
		return canceled(err)
	}

	// Stage 2: validate.
	if err := c.commit(e, StateValidating, nil); err != nil {
		return staleOut(err)
	}
	if err := validate(ctx, req); err != nil {
		// Retain the history up to Validating and record the failure as its
		// own terminal commit before handing back a processable error.
		ve := &ValidationError{RequestID: e.id, Seq: c.peekSeq(e), Cause: err}
		_ = c.commit(e, StateValidationFailed, ve)
		return finish(terminalResult{err: ve})
	}
	if err := ctx.Err(); err != nil {
		return canceled(err)
	}

	// Stage 3: invoke. The handler runs in a tracked goroutine so cancellation
	// returns immediately while Close can still drain it within a bound.
	if err := c.commit(e, StateInvoking, nil); err != nil {
		return staleOut(err)
	}
	type invokeOutcome struct {
		resp any
		err  error
	}
	outCh := make(chan invokeOutcome, 1)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		resp, err := invoke(ctx, req)
		outCh <- invokeOutcome{resp: resp, err: err}
	}()

	select {
	case out := <-outCh:
		if out.err != nil {
			// Transient failure: terminal for this attempt, retryable through
			// Retry. The request leaves the pipeline in Failed, its prior
			// state fully retained in the history.
			_ = c.commit(e, StateFailed, out.err)
			return finish(terminalResult{resp: out.resp, err: out.err})
		}
		_ = c.commit(e, StateSucceeded, nil)
		return finish(terminalResult{resp: out.resp})
	case <-ctx.Done():
		return canceled(ctx.Err())
	case <-c.closeCh:
		return canceled(context.Canceled)
	}
}

// peekSeq returns the sequence of the most recent commit, used to correlate a
// ValidationError with its history.
func (c *Coordinator) peekSeq(e *requestEntry) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.commits) == 0 {
		return 0
	}
	return e.commits[len(e.commits)-1].Seq
}

// commit appends a transition if it follows the legal lifecycle. Out-of-order
// writes are rejected instead of mutating retained state. Observers are
// notified without holding the entry lock, and the single-writer guarantee
// means notification order matches commit order for every observer.
func (c *Coordinator) commit(e *requestEntry, to State, cause error) error {
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.mu.Unlock()

	e.mu.Lock()
	if !canTransition(e.state, to) {
		err := &StaleCommitError{RequestID: e.id, From: e.state, To: to, Seq: seq}
		e.mu.Unlock()
		c.recordStale()
		return err
	}
	cm := Commit{Seq: seq, RequestID: e.id, Attempt: e.attempt, State: to, Err: cause}
	e.state = to
	e.commits = append(e.commits, cm)
	observers := c.opts.commitObservers
	complete := c.opts.OnComplete
	e.mu.Unlock()

	for _, ob := range observers {
		ob(cm)
	}
	if to.Terminal() && complete != nil {
		complete(cm)
	}
	return nil
}

func (c *Coordinator) recordStale() {
	c.statsMu.Lock()
	c.staleRejected++
	c.statsMu.Unlock()
}

// Snapshot returns the latest commit recorded for id, if any.
func (c *Coordinator) Snapshot(id string) (Commit, bool) {
	c.mu.Lock()
	e, ok := c.requests[id]
	c.mu.Unlock()
	if !ok {
		return Commit{}, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.commits) == 0 {
		return Commit{}, false
	}
	return e.commits[len(e.commits)-1], true
}

// History returns a copy of every commit recorded for id in Seq order.
func (c *Coordinator) History(id string) ([]Commit, bool) {
	c.mu.Lock()
	e, ok := c.requests[id]
	c.mu.Unlock()
	if !ok {
		return nil, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Commit, len(e.commits))
	copy(out, e.commits)
	return out, true
}

// CurrentState returns the state the request is in.
func (c *Coordinator) CurrentState(id string) (State, bool) {
	c.mu.Lock()
	e, ok := c.requests[id]
	c.mu.Unlock()
	if !ok {
		return StateUnknown, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state, true
}

// Stats reports coordinator counters.
func (c *Coordinator) Stats() Stats {
	c.mu.Lock()
	entries := make([]*requestEntry, 0, len(c.requests))
	for _, e := range c.requests {
		entries = append(entries, e)
	}
	c.mu.Unlock()

	var s Stats
	s.Requests = len(entries)
	for _, e := range entries {
		e.mu.Lock()
		if e.inflight {
			s.InFlight++
		}
		switch e.state {
		case StateSucceeded:
			s.Succeeded++
		case StateFailed:
			s.Failed++
		case StateValidationFailed:
			s.ValidationFail++
		case StateCanceled:
			s.Canceled++
		}
		e.mu.Unlock()
	}
	c.statsMu.Lock()
	s.StaleRejected = c.staleRejected
	c.statsMu.Unlock()
	return s
}

// Close stops scheduling new requests and waits for in-flight handlers,
// bounded by the configured shutdown timeout. It is idempotent.
func (c *Coordinator) Close() error {
	timeout := c.opts.ShutdownTimeout
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.Shutdown(ctx)
}

// Shutdown behaves like Close but derives the bound from ctx.
func (c *Coordinator) Shutdown(ctx context.Context) error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		close(c.closeCh)
	})

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
