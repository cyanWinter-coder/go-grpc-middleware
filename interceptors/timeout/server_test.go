// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCoordinatorCommitsHandlerSuccessOnce(t *testing.T) {
	c := newCoordinator(time.Second)
	ctx, cancel := c.start(context.Background())
	defer cancel()

	type resp struct{ v string }
	o, won := c.commitHandler(&resp{v: "ok"}, nil)
	require.True(t, won)
	assert.Equal(t, stateSucceeded, c.State())

	// Stale timer and cancel callbacks after the commit must be rejected.
	stale, won := c.commitDeadlineExceeded()
	require.False(t, won)
	assert.Same(t, o, stale)
	_, won = c.commitCanceled(context.Canceled)
	require.False(t, won)

	select {
	case <-c.Done():
	case <-time.After(time.Second):
		t.Fatal("commit did not close Done")
	}
	assert.NoError(t, ctx.Err())
}

func TestCoordinatorDeadlineBeatsLateCancel(t *testing.T) {
	// Client cancel after the server deadline: the deadline keeps the terminal
	// state and the cancel must not change it.
	c := newCoordinator(20 * time.Millisecond)
	ctx, cancel := c.start(context.Background())
	defer cancel()

	select {
	case <-c.Done():
	case <-time.After(time.Second):
		t.Fatal("timeout did not commit")
	}
	require.Equal(t, stateDeadlineExceeded, c.State())

	_, won := c.commitCanceled(context.Canceled)
	require.False(t, won)
	require.Equal(t, stateDeadlineExceeded, c.State())

	o := c.Result()
	st, ok := status.FromError(o.err)
	require.True(t, ok)
	assert.Equal(t, codes.DeadlineExceeded, st.Code())
	// The derived context itself expired, it was not merely canceled.
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
}

func TestCoordinatorCancelBeatsLateTimeout(t *testing.T) {
	parent, parentCancel := context.WithCancel(context.Background())
	c := newCoordinator(time.Second)
	ctx, cancel := c.start(parent)
	defer cancel()

	parentCancel()

	select {
	case <-c.Done():
	case <-time.After(time.Second):
		t.Fatal("cancel did not commit")
	}
	require.Equal(t, stateCanceled, c.State())

	// A later timer firing must not overwrite the canceled state.
	_, won := c.commitDeadlineExceeded()
	require.False(t, won)
	require.Equal(t, stateCanceled, c.State())

	o := c.Result()
	st, ok := status.FromError(o.err)
	require.True(t, ok)
	assert.Equal(t, codes.Canceled, st.Code())
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestCoordinatorHandlerContextErrorDefersToCommittedState(t *testing.T) {
	c := newCoordinator(20 * time.Millisecond)
	_, cancel := c.start(context.Background())
	defer cancel()

	<-c.Done()

	// Handler finally returns, citing the context. The committed deadline wins.
	o, won := c.commitHandler(nil, context.DeadlineExceeded)
	require.False(t, won)
	assert.Equal(t, stateDeadlineExceeded, c.State())
	st, ok := status.FromError(o.err)
	require.True(t, ok)
	assert.Equal(t, codes.DeadlineExceeded, st.Code())
}

func TestCoordinatorHandlerBusinessErrorIsTerminal(t *testing.T) {
	c := newCoordinator(time.Second)
	_, cancel := c.start(context.Background())
	defer cancel()

	bizErr := status.Error(codes.InvalidArgument, "bad request")
	o, won := c.commitHandler(nil, bizErr)
	require.True(t, won)
	assert.Equal(t, stateFailed, c.State())

	gotResp, gotErr := resultOf(o)
	assert.Nil(t, gotResp)
	assert.Same(t, bizErr, gotErr)

	_, won = c.commitCanceled(context.Canceled)
	require.False(t, won)
	assert.Equal(t, stateFailed, c.State())
}

func TestCoordinatorConcurrentCommitHasSingleWinner(t *testing.T) {
	c := newCoordinator(time.Second)
	_, cancel := c.start(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	winners := make(chan bool, 100)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, won := c.commitDeadlineExceeded()
			winners <- won
		}()
	}
	wg.Wait()
	close(winners)

	wonCount := 0
	for won := range winners {
		if won {
			wonCount++
		}
	}
	assert.Equal(t, 1, wonCount)
	assert.Equal(t, stateDeadlineExceeded, c.State())
}

func TestCoordinatorZeroTimeoutLeavesParentInControl(t *testing.T) {
	c := newCoordinator(0)
	ctx, cancel := c.start(context.Background())
	defer cancel()

	// No deadline should be attached by the interceptor.
	_, hasDeadline := ctx.Deadline()
	assert.False(t, hasDeadline)

	cancel()
	// start's parent watcher only observes the parent, which is still alive;
	// stopping the interceptor must not commit a state on its own.
	assert.Equal(t, statePending, c.State())

	parent, parentCancel := context.WithCancel(context.Background())
	c2 := newCoordinator(0)
	ctx2, stop2 := c2.start(parent)
	defer stop2()
	parentCancel()
	select {
	case <-c2.Done():
	case <-time.After(time.Second):
		t.Fatal("parent cancel did not commit")
	}
	require.ErrorIs(t, ctx2.Err(), context.Canceled)
	assert.Equal(t, stateCanceled, c2.State())
}

func TestResultOfNilOutcome(t *testing.T) {
	resp, err := resultOf(nil)
	assert.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unknown, st.Code())
}

func TestStopIsIdempotent(t *testing.T) {
	c := newCoordinator(time.Minute)
	_, stop := c.start(context.Background())
	stop()
	stop()
	assert.NotPanics(t, func() { stop() })
}

func TestStaleCallbackCannotChangeCommittedResult(t *testing.T) {
	c := newCoordinator(time.Second)
	_, cancel := c.start(context.Background())
	defer cancel()

	first, won := c.commitHandler("first", nil)
	require.True(t, won)

	second, won := c.commitHandler("second", nil)
	require.False(t, won)
	assert.Same(t, first, second)
	assert.Equal(t, "first", c.Result().resp)
}
