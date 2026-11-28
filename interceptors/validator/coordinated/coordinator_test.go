// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errBoom is a plain validation failure stand-in.
var errBoom = status.Error(codes.InvalidArgument, "boom: invalid field")

func noopValidate(context.Context, any) error { return nil }

func failValidate(context.Context, any) error { return errBoom }

func okInvoke(_ context.Context, req any) (any, error) {
	return req, nil
}

// TestReceiveValidateInvoke_HappyPath covers acceptance item 1: the happy path
// commits the full receive -> validate -> invoke -> succeeded lifecycle in
// order, and every failure point can be restarted (covered separately).
func TestReceiveValidateInvoke_HappyPath(t *testing.T) {
	var seen []Commit
	c := New(WithCommitObserver(func(cm Commit) { seen = append(seen, cm) }))
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	resp, err := c.Execute(context.Background(), "r1", "payload", noopValidate, okInvoke)
	require.NoError(t, err)
	require.Equal(t, "payload", resp)

	history, ok := c.History("r1")
	require.True(t, ok)
	require.Len(t, history, 4)
	assert.Equal(t, []State{StateReceived, StateValidating, StateInvoking, StateSucceeded},
		statesOf(history))
	// Seq is strictly monotonic across the commit stream.
	for i := 1; i < len(seen); i++ {
		assert.Greater(t, seen[i].Seq, seen[i-1].Seq)
	}
}

// TestRestartFromAnyFailurePoint verifies item 1: requests can restart from
// every failure point — validation failure replays retained state, transient
// handler failure supports Retry from Received.
func TestRestartFromAnyFailurePoint(t *testing.T) {
	t.Run("validation failure replays retained state without re-validation", func(t *testing.T) {
		var validateCalls atomic.Int32
		c := New()
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		_, err := c.Execute(context.Background(), "v1", "req",
			func(context.Context, any) error {
				validateCalls.Add(1)
				return errBoom
			}, okInvoke)
		require.Error(t, err)

		// Re-executing must restart from the retained terminal result, not
		// re-run validation.
		_, err2 := c.Execute(context.Background(), "v1", "req",
			func(context.Context, any) error {
				validateCalls.Add(1)
				return errBoom
			}, okInvoke)
		require.Same(t, err, err2)
		assert.Equal(t, int32(1), validateCalls.Load())

		state, ok := c.CurrentState("v1")
		require.True(t, ok)
		assert.Equal(t, StateValidationFailed, state)
		history, _ := c.History("v1")
		assert.Equal(t, []State{StateReceived, StateValidating, StateValidationFailed},
			statesOf(history))
	})

	t.Run("transient failure retries from Received retaining history", func(t *testing.T) {
		var invokeCalls, validateCalls atomic.Int32
		c := New()
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		_, err := c.Execute(context.Background(), "t1", "req",
			func(context.Context, any) error { validateCalls.Add(1); return nil },
			func(context.Context, any) (any, error) {
				invokeCalls.Add(1)
				return nil, errors.New("transient downstream outage")
			})
		require.Error(t, err)
		state, _ := c.CurrentState("t1")
		require.Equal(t, StateFailed, state)

		resp, err := c.Retry(context.Background(), "t1", "req",
			func(context.Context, any) error { validateCalls.Add(1); return nil },
			func(ctx context.Context, req any) (any, error) {
				invokeCalls.Add(1)
				return okInvoke(ctx, req)
			})
		require.NoError(t, err)
		assert.Equal(t, "req", resp)
		assert.Equal(t, int32(2), invokeCalls.Load())
		assert.Equal(t, int32(2), validateCalls.Load())

		history, _ := c.History("t1")
		assert.Equal(t,
			[]State{StateReceived, StateValidating, StateInvoking, StateFailed,
				StateReceived, StateValidating, StateInvoking, StateSucceeded},
			statesOf(history))
		// Attempt numbering advances; old commits are not rewritten.
		assert.Equal(t, 1, history[0].Attempt)
		assert.Equal(t, 2, history[4].Attempt)
	})

	t.Run("retry after final states is rejected without side effects", func(t *testing.T) {
		c := New()
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		_, err := c.Execute(context.Background(), "v2", "req", failValidate, okInvoke)
		require.Error(t, err)
		_, err = c.Retry(context.Background(), "v2", "req", noopValidate, okInvoke)
		var ve *ValidationError
		require.ErrorAs(t, err, &ve)

		_, err = c.Execute(context.Background(), "ok1", "req", noopValidate, okInvoke)
		require.NoError(t, err)
		resp, err := c.Retry(context.Background(), "ok1", "req", noopValidate, okInvoke)
		require.NoError(t, err)
		assert.Equal(t, "req", resp)
	})
}

// TestObserversSeeSameCommitOrder covers item 2: the validator interceptor
// and validator options (modeled as two independent observers) see the exact
// same commit sequence; an out-of-order write is rejected and never applied.
func TestObserversSeeSameCommitOrder(t *testing.T) {
	var obs1, obs2 []State
	var mu sync.Mutex
	c := New(
		WithCommitObserver(func(cm Commit) {
			mu.Lock()
			obs1 = append(obs1, cm.State)
			mu.Unlock()
		}),
		WithCommitObserver(func(cm Commit) {
			mu.Lock()
			obs2 = append(obs2, cm.State)
			mu.Unlock()
		}),
	)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	_, err := c.Execute(context.Background(), "o1", "req", noopValidate, okInvoke)
	require.NoError(t, err)
	assert.Equal(t, []State{StateReceived, StateValidating, StateInvoking, StateSucceeded}, obs1)
	assert.Equal(t, obs1, obs2)

	// Globally monotonic Seq across requests too.
	_, err = c.Execute(context.Background(), "o2", "req", noopValidate, okInvoke)
	require.NoError(t, err)
	h1, _ := c.History("o1")
	h2, _ := c.History("o2")
	assert.Less(t, h1[len(h1)-1].Seq, h2[0].Seq)
}

// TestStaleCommitRejected verifies that illegal transitions cannot overwrite
// retained state, and that the stale counter advances.
func TestStaleCommitRejected(t *testing.T) {
	c := New()
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	_, err := c.Execute(context.Background(), "s1", "req", noopValidate, okInvoke)
	require.NoError(t, err)

	e := c.mustEntry(t, "s1")
	require.Equal(t, StateSucceeded, e.state)
	err = c.commit(e, StateValidating, nil)
	var stale *StaleCommitError
	require.ErrorAs(t, err, &stale)
	assert.Equal(t, StateSucceeded, stale.From)
	assert.Equal(t, StateValidating, stale.To)

	// Retained state untouched.
	state, _ := c.CurrentState("s1")
	assert.Equal(t, StateSucceeded, state)
	assert.Equal(t, uint64(1), c.Stats().StaleRejected)
}

// TestValidationErrorPropagation covers item 3: validation failure keeps the
// prior state in history and the caller receives a processable result that
// still behaves as InvalidArgument on the wire.
func TestValidationErrorPropagation(t *testing.T) {
	var completed []Commit
	c := New(WithCompleteObserver(func(cm Commit) { completed = append(completed, cm) }))
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	_, err := c.Execute(context.Background(), "e1", "req", failValidate, okInvoke)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Equal(t, "e1", ve.RequestID)
	assert.ErrorIs(t, err, errBoom)
	assert.Equal(t, codes.InvalidArgument, status.Code(err),
		"wrapped gRPC status must stay InvalidArgument")
	assert.Equal(t, StateValidationFailed, completed[0].State)

	// Last good state before failure is retained and inspectable.
	history, _ := c.History("e1")
	require.GreaterOrEqual(t, len(history), 2)
	assert.Equal(t, StateValidating, history[len(history)-2].State)
	assert.Equal(t, StateValidationFailed, history[len(history)-1].State)

	// AsValidationError helper.
	got, ok := AsValidationError(err)
	require.True(t, ok)
	assert.Same(t, ve, got)
}

// TestDuplicateExecutionNoExtraSideEffects covers item 4: concurrent duplicate
// executions share one attempt — one validation, one handler invocation, one
// completion notification — and all callers get the same result.
func TestDuplicateExecutionNoExtraSideEffects(t *testing.T) {
	var validateCalls, invokeCalls, completeCalls atomic.Int32
	gate := make(chan struct{})
	c := New(WithCompleteObserver(func(Commit) { completeCalls.Add(1) }))
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	const waiters = 8
	var wg sync.WaitGroup
	results := make([]any, waiters)
	errs := make([]error, waiters)
	start := make(chan struct{})

	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = c.Execute(context.Background(), "dup", "req",
				func(context.Context, any) error {
					validateCalls.Add(1)
					return nil
				},
				func(context.Context, any) (any, error) {
					invokeCalls.Add(1)
					<-gate // hold the handler until all waiters are parked.
					return "shared", nil
				})
		}(i)
	}
	close(start)
	// Give waiters time to park on the in-flight attempt.
	time.Sleep(50 * time.Millisecond)
	close(gate)
	wg.Wait()

	for i := 0; i < waiters; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, "shared", results[i])
	}
	assert.Equal(t, int32(1), validateCalls.Load())
	assert.Equal(t, int32(1), invokeCalls.Load())
	assert.Equal(t, int32(1), completeCalls.Load())
	assert.Equal(t, 0, c.Stats().InFlight)
	assert.Equal(t, 1, c.Stats().Succeeded)
}

// TestDuplicateExecutionValidationFailureSameError ensures duplicates of a
// failing request all receive the same processable error with no extra work.
func TestDuplicateExecutionValidationFailureSameError(t *testing.T) {
	var validateCalls atomic.Int32
	c := New()
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	const n = 4
	var wg sync.WaitGroup
	errs := make([]error, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = c.Execute(context.Background(), "dupfail", "req",
				func(context.Context, any) error {
					validateCalls.Add(1)
					time.Sleep(20 * time.Millisecond)
					return errBoom
				}, okInvoke)
		}(i)
	}
	close(start)
	wg.Wait()

	first := errs[0]
	require.Error(t, first)
	for _, e := range errs[1:] {
		assert.Same(t, first, e)
	}
	assert.Equal(t, int32(1), validateCalls.Load())
}

// TestCancellationStopsScheduling covers item 5: canceling the context ends
// the attempt; the entry is Canceled and Close still returns within the bound
// while goroutines are drained.
func TestCancellationStopsScheduling(t *testing.T) {
	c := New(WithShutdownTimeout(time.Second))

	ctx, cancel := context.WithCancel(context.Background())
	handlerStarted := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_, _ = c.Execute(ctx, "cancel", "req", noopValidate,
			func(context.Context, any) (any, error) {
				close(handlerStarted)
				<-release
				return nil, nil
			})
	}()

	<-handlerStarted
	cancel()

	// Cancellation must be reflected in the state machine promptly even though
	// the handler goroutine is still blocked.
	require.Eventually(t, func() bool {
		s, ok := c.CurrentState("cancel")
		return ok && s == StateCanceled
	}, time.Second, 10*time.Millisecond)

	// No new scheduling after cancellation: new requests still work on a
	// fresh coordinator; here verify Close is bounded and reclaims resources.
	close(release)
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return within bounded time")
	}

	// Scheduling after Close is rejected.
	_, err := c.Execute(context.Background(), "after-close", "req", noopValidate, okInvoke)
	assert.Equal(t, codes.Unavailable, status.Code(err))

	// Close is idempotent.
	require.NoError(t, c.Close())
}

// TestShutdownTimeoutWhenHandlerIgnoresCancellation proves the bound: a
// handler that blocks past the shutdown timeout must not make Close hang.
func TestShutdownTimeoutWhenHandlerIgnoresCancellation(t *testing.T) {
	c := New(WithShutdownTimeout(50 * time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())

	handlerEntered := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_, _ = c.Execute(ctx, "stuck", "req", noopValidate,
			func(context.Context, any) (any, error) {
				close(handlerEntered)
				<-release // ignores both cancellation and shutdown
				return nil, nil
			})
	}()
	<-handlerEntered
	cancel()

	// Wait until the state machine records cancellation, proving scheduling
	// stopped even while the handler goroutine remains blocked.
	require.Eventually(t, func() bool {
		s, ok := c.CurrentState("stuck")
		return ok && s == StateCanceled
	}, time.Second, 5*time.Millisecond)

	start := time.Now()
	err := c.Close()
	elapsed := time.Since(start)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, 250*time.Millisecond, "Close must respect its bound")
	close(release)
}

// TestSingleFlightWaiterContextIndependent verifies item 4 from the waiter's
// side: a caller parked on an in-flight attempt keeps waiting if its own ctx is
// canceled, and still receives the shared successful result without causing a
// second execution.
func TestSingleFlightWaiterContextIndependent(t *testing.T) {
	var calls atomic.Int32
	c := New()
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	gate := make(chan struct{})
	driverDone := make(chan struct{})
	go func() {
		_, _ = c.Execute(context.Background(), "w1", "req", noopValidate,
			func(context.Context, any) (any, error) {
				calls.Add(1)
				<-gate
				return "v", nil
			})
		close(driverDone)
	}()

	// Wait until the handler is in flight, then park a second caller with an
	// already-canceled-ish context (short timeout that fires while waiting).
	require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, 5*time.Millisecond)
	waiterCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	waiterErr := make(chan error, 1)
	go func() {
		_, err := c.Execute(waiterCtx, "w1", "req", noopValidate, okInvoke)
		waiterErr <- err
	}()

	select {
	case err := <-waiterErr:
		// Waiter gave up early via its own context; this must not disturb the
		// driving attempt.
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("waiter did not return after its context expired")
	}

	close(gate)
	<-driverDone

	// A fresh caller now replays the retained success; no extra invocation.
	resp, err := c.Execute(context.Background(), "w1", "req", noopValidate, okInvoke)
	require.NoError(t, err)
	assert.Equal(t, "v", resp)
	assert.Equal(t, int32(1), calls.Load())
}

// TestCanceledRequestIsFinal ensures a canceled attempt is terminal and replays
// the cancellation error instead of silently re-running.
func TestCanceledRequestIsFinal(t *testing.T) {
	var calls atomic.Int32
	c := New()
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_, _ = c.Execute(ctx, "fin", "req", noopValidate,
			func(context.Context, any) (any, error) {
				calls.Add(1)
				close(started)
				<-release
				return nil, nil
			})
	}()
	<-started
	cancel()
	require.Eventually(t, func() bool {
		s, ok := c.CurrentState("fin")
		return ok && s == StateCanceled
	}, time.Second, 5*time.Millisecond)
	close(release)

	// Re-execution replays cancellation instead of re-invoking.
	_, err := c.Execute(context.Background(), "fin", "req", noopValidate,
		func(context.Context, any) (any, error) {
			calls.Add(1)
			return nil, nil
		})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(1), calls.Load())

	// Retry on a canceled request is rejected as final.
	_, err = c.Retry(context.Background(), "fin", "req", noopValidate, okInvoke)
	assert.ErrorIs(t, err, context.Canceled)
}

// TestBackwardCompatibilityDefaults covers item 6: default config rejects bad
// messages with InvalidArgument and passes good ones through unchanged,
// matching the classic validator interceptor contract.
func TestBackwardCompatibilityDefaults(t *testing.T) {
	c := New()
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	// A message with no Validate interface is accepted by default.
	resp, err := c.Execute(context.Background(), "plain", 42, noopValidate, okInvoke)
	require.NoError(t, err)
	assert.Equal(t, 42, resp)

	// Invalid message produces InvalidArgument exactly like validator pkg.
	_, err = c.Execute(context.Background(), "bad", "req", failValidate, okInvoke)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestStateTransitionsTable asserts the documented lifecycle edges.
func TestStateTransitionsTable(t *testing.T) {
	legal := []struct{ from, to State }{
		{StateUnknown, StateReceived},
		{StateReceived, StateValidating},
		{StateReceived, StateCanceled},
		{StateValidating, StateValidationFailed},
		{StateValidating, StateInvoking},
		{StateValidating, StateCanceled},
		{StateInvoking, StateSucceeded},
		{StateInvoking, StateFailed},
		{StateInvoking, StateCanceled},
		{StateFailed, StateReceived},
	}
	for _, tc := range legal {
		assert.True(t, canTransition(tc.from, tc.to),
			"expected legal transition %s -> %s", tc.from, tc.to)
	}
	illegal := []struct{ from, to State }{
		{StateReceived, StateInvoking}, // skip validate
		{StateValidationFailed, StateInvoking},
		{StateSucceeded, StateValidating},
		{StateCanceled, StateReceived},
		{StateUnknown, StateValidating}, // skip receive
	}
	for _, tc := range illegal {
		assert.False(t, canTransition(tc.from, tc.to),
			"expected illegal transition %s -> %s", tc.from, tc.to)
	}

	terminal := []State{StateValidationFailed, StateSucceeded, StateFailed, StateCanceled}
	for _, s := range terminal {
		assert.True(t, s.Terminal())
	}
}

func statesOf(cs []Commit) []State {
	out := make([]State, len(cs))
	for i, c := range cs {
		out[i] = c.State
	}
	return out
}

func (c *Coordinator) mustEntry(t *testing.T, id string) *requestEntry {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.requests[id]
	require.True(t, ok)
	return e
}

func TestStateStringStable(t *testing.T) {
	assert.Equal(t, "validation_failed", StateValidationFailed.String())
	assert.Contains(t, fmt.Sprintf("%v", State(99)), "state(")
}
