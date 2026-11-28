// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var testUnaryInfo = &grpc.UnaryServerInfo{FullMethod: "/test.TestService/Ping"}

func okHandler(resp any) grpc.UnaryHandler {
	return func(context.Context, any) (any, error) {
		return resp, nil
	}
}

func TestManagerDuplicateRequestsShareOneResult(t *testing.T) {
	m := NewManager()
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	const joinerCount = 4

	allJoined := make(chan struct{})
	release := make(chan struct{})
	barrier := make(chan struct{})
	var runs atomic.Int32
	handler := func(context.Context, any) (any, error) {
		runs.Add(1)
		// Block until every concurrent caller has joined this in-flight call
		// so the leader cannot finish and free the slot before they arrive.
		// active counts the leader plus every registered joiner.
		for m.InFlight() < joinerCount {
			time.Sleep(time.Millisecond)
		}
		close(allJoined)
		<-release
		return "shared", nil
	}

	var wg sync.WaitGroup
	results := make([]any, joinerCount)
	errs := make([]error, joinerCount)
	for i := 0; i < joinerCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-barrier
			results[idx], errs[idx] = m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
		}(i)
	}
	// Release every caller at once so they race into the manager together.
	close(barrier)

	select {
	case <-allJoined:
	case <-time.After(time.Second):
		t.Fatal("not all callers joined the in-flight call")
	}
	close(release)
	wg.Wait()

	assert.Equal(t, int32(1), runs.Load(), "handler must run exactly once")
	for i, err := range errs {
		require.NoError(t, err)
		assert.Equal(t, "shared", results[i])
	}
	assert.Equal(t, int64(0), m.active.Load())
}

func TestManagerCachedResultIsReusedAndPurgeIsRepeatable(t *testing.T) {
	m := NewManager(WithResultCacheTTL(time.Minute))
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	var runs atomic.Int32
	handler := func(context.Context, any) (any, error) {
		runs.Add(1)
		return "cached", nil
	}

	for i := 0; i < 3; i++ {
		resp, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
		require.NoError(t, err)
		assert.Equal(t, "cached", resp)
	}
	assert.Equal(t, int32(1), runs.Load(), "later requests must reuse the cached result")

	require.NotPanics(t, func() {
		m.PurgeCache()
		m.PurgeCache()
	})

	resp, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
	require.NoError(t, err)
	assert.Equal(t, "cached", resp)
	assert.Equal(t, int32(2), runs.Load(), "cache purge must force a fresh execution")
}

func TestManagerCacheEntryExpires(t *testing.T) {
	m := NewManager(WithResultCacheTTL(20 * time.Millisecond))
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	var runs atomic.Int32
	handler := func(context.Context, any) (any, error) {
		return runs.Add(1), nil
	}

	first, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
	require.NoError(t, err)
	second, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
	require.NoError(t, err)
	assert.Equal(t, first, second)

	time.Sleep(30 * time.Millisecond)

	third, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
	require.NoError(t, err)
	assert.NotEqual(t, second, third)
}

func TestManagerRejectsRequestsAfterShutdown(t *testing.T) {
	m := NewManager()
	require.NoError(t, m.Shutdown(context.Background()))

	resp, err := m.runUnary(context.Background(), "req", testUnaryInfo, okHandler("x"), time.Second)
	assert.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unavailable, st.Code())
	assert.Equal(t, int64(0), m.active.Load())
}

func TestManagerShutdownWaitsForInFlight(t *testing.T) {
	m := NewManager()

	started := make(chan struct{})
	release := make(chan struct{})
	handler := func(context.Context, any) (any, error) {
		close(started)
		<-release
		return "done", nil
	}
	go func() {
		_, _ = m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("call never started")
	}

	shutdownErr := make(chan error, 1)
	go func() {
		shutdownErr <- m.Shutdown(context.Background())
	}()

	// Shutdown must wait while the call is still in flight.
	select {
	case err := <-shutdownErr:
		t.Fatalf("shutdown returned before the call settled: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-shutdownErr:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("shutdown did not return after the call settled")
	}
	assert.Equal(t, int64(0), m.active.Load())
}

func TestManagerShutdownIsIdempotentAndReusableForCleanup(t *testing.T) {
	m := NewManager()

	require.NoError(t, m.Close())
	require.NoError(t, m.Close())

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.NoError(t, m.Shutdown(ctx))
}

func TestManagerShutdownIsIdempotentUnderConcurrentCallers(t *testing.T) {
	m := NewManager()

	// Concurrent and repeated shutdowns all observe the same settled state;
	// the closed flag and settled channel must never double-close.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			assert.NoError(t, m.Shutdown(ctx))
		}()
	}
	wg.Wait()
	assert.Equal(t, int64(0), m.InFlight())
	require.NoError(t, m.Close())
	require.NoError(t, m.Close())
}

func TestManagerShutdownCancelsInFlightCall(t *testing.T) {
	m := NewManager()

	observed := make(chan error, 1)
	handler := func(ctx context.Context, _ any) (any, error) {
		<-ctx.Done()
		observed <- ctx.Err()
		return nil, ctx.Err()
	}
	go func() {
		_, _ = m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Minute)
	}()

	// Let the call enter the handler and block on its context.
	require.Eventually(t, func() bool { return m.active.Load() == 1 }, time.Second, time.Millisecond)
	require.NoError(t, m.Close())
	select {
	case err := <-observed:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("in-flight handler was not signaled on shutdown")
	}
}

func TestManagerKeyFuncCanOptOut(t *testing.T) {
	m := NewManager(WithUnaryKeyFunc(func(context.Context, *grpc.UnaryServerInfo, any) (string, bool) {
		return "", false
	}))
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	var runs atomic.Int32
	barrier := make(chan struct{})
	handler := func(context.Context, any) (any, error) {
		runs.Add(1)
		<-barrier
		return "private", nil
	}

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
			assert.NoError(t, err)
		}()
	}
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, int32(3), runs.Load())
	close(barrier)
	wg.Wait()
}

func TestManagerLeaderFailureIsPropagatedToJoiners(t *testing.T) {
	m := NewManager()
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	bizErr := status.Error(codes.ResourceExhausted, "boom")
	started := make(chan struct{})
	var startOnce sync.Once
	release := make(chan struct{})
	handler := func(context.Context, any) (any, error) {
		startOnce.Do(func() { close(started) })
		<-release
		return nil, bizErr
	}

	errs := make(chan error, 2)
	go func() {
		_, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
		errs <- err
	}()
	go func() {
		_, err := m.runUnary(context.Background(), "req", testUnaryInfo, handler, time.Second)
		errs <- err
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("leader never started")
	}
	close(release)

	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			assert.Same(t, bizErr, err)
		case <-time.After(time.Second):
			t.Fatal("joiner did not return the committed failure")
		}
	}
}
