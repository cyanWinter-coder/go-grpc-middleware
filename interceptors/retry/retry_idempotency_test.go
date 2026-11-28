// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package retry

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcMetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// controllableClientStream is a ClientStream mock whose RecvMsg blocks until released and whose
// CloseSend calls are counted so idempotency can be asserted.
type controllableClientStream struct {
	name string

	mu            sync.Mutex
	recvErr       error
	closeSendErr  error
	closeSendHits int
	sendHits      int

	release chan struct{}
	once    sync.Once
}

func newControllableClientStream(name string, recvErr error) *controllableClientStream {
	return &controllableClientStream{name: name, recvErr: recvErr, release: make(chan struct{})}
}

func (c *controllableClientStream) Header() (grpcMetadata.MD, error) { return nil, nil }
func (c *controllableClientStream) Trailer() grpcMetadata.MD         { return nil }
func (c *controllableClientStream) Context() context.Context         { return context.Background() }

func (c *controllableClientStream) CloseSend() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeSendHits++
	return c.closeSendErr
}

func (c *controllableClientStream) SendMsg(any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sendHits++
	return nil
}

func (c *controllableClientStream) RecvMsg(any) error {
	<-c.release
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recvErr
}

func (c *controllableClientStream) unblock() {
	c.once.Do(func() { close(c.release) })
}

func (c *controllableClientStream) closeSendCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeSendHits
}

func newTestRetryingStream(t *testing.T, parent context.Context, first grpc.ClientStream) *serverStreamingRetryingStream {
	t.Helper()
	callOpts := reuseOrNewWithCallOptions(defaultOptions, []CallOption{
		WithMax(3),
		WithBackoff(BackoffLinear(0)),
		WithCodes(codes.Unavailable),
	})
	s := &serverStreamingRetryingStream{
		ClientStream: first,
		epoch:        1,
		parentCtx:    parent,
		callOpts:     callOpts,
	}
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		return newControllableClientStream("replacement", io.EOF), nil
	}
	return s
}

func TestRetryingStreamCloseSendIdempotent(t *testing.T) {
	t.Parallel()
	first := newControllableClientStream("first", nil)
	s := newTestRetryingStream(t, context.Background(), first)

	require.NoError(t, s.CloseSend())
	require.NoError(t, s.CloseSend())
	require.NoError(t, s.CloseSend())
	require.Equal(t, 1, first.closeSendCount(), "underlying CloseSend runs exactly once")
}

func TestRetryingStreamCancelledParentIsNotReactivated(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	// The first attempt returns a retriable error and is already unblocked, so the stream
	// enters the retry loop where the cancellation guard lives.
	first := newControllableClientStream("first", status.Error(codes.Unavailable, "gone"))
	first.unblock()
	s := newTestRetryingStream(t, ctx, first)
	streamerCalls := 0
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		streamerCalls++
		return newControllableClientStream("replacement", io.EOF), nil
	}

	cancel()
	err := s.RecvMsg(nil)
	require.Error(t, err)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.True(t, s.isClosed())
	require.Equal(t, 0, streamerCalls, "a cancelled parent must not trigger a redial")

	// Late reads return the committed terminal error and cannot reactivate the stream.
	err2 := s.RecvMsg(nil)
	require.Equal(t, err, err2)
	require.Equal(t, 0, streamerCalls)
}

func TestRetryingStreamHardFailureFreezesTerminalState(t *testing.T) {
	t.Parallel()
	hardErr := status.Error(codes.Internal, "not retriable")
	first := newControllableClientStream("first", hardErr)
	first.unblock()
	s := newTestRetryingStream(t, context.Background(), first)
	streamerCalls := 0
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		streamerCalls++
		return newControllableClientStream("replacement", io.EOF), nil
	}

	err := s.RecvMsg(nil)
	require.ErrorIs(t, err, hardErr)
	require.True(t, s.isClosed())
	require.Equal(t, 0, streamerCalls, "non-retriable errors do not redial")

	err = s.RecvMsg(nil)
	require.ErrorIs(t, err, hardErr, "the same terminal error is returned idempotently")
	require.Equal(t, 0, streamerCalls)
}

// staleFirstStream blocks RecvMsg until its owner marks it superseded, then returns a retriable
// error tagged to the old epoch, modelling a response arriving after the attempt was replaced.
type staleFirstStream struct {
	*controllableClientStream
	started    chan struct{}
	superseded chan struct{}
	startOnce  sync.Once
}

func (c *staleFirstStream) RecvMsg(any) error {
	c.startOnce.Do(func() { close(c.started) })
	<-c.superseded
	return status.Error(codes.Unavailable, "late response from abandoned attempt")
}

func TestRetryingStreamStaleResponseIsDiscarded(t *testing.T) {
	t.Parallel()
	first := &staleFirstStream{
		controllableClientStream: newControllableClientStream("first", nil),
		started:                  make(chan struct{}),
		superseded:               make(chan struct{}),
	}
	replacement := newControllableClientStream("replacement", io.EOF)
	s := newTestRetryingStream(t, context.Background(), first)
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		return replacement, nil
	}

	done := make(chan error, 1)
	go func() { done <- s.RecvMsg(nil) }()

	// Wait until the first RecvMsg is in flight and has observed the original epoch.
	<-first.started

	// Advance the epoch (a newer attempt starts) and only then release the abandoned read.
	s.setStream(replacement)
	close(first.superseded)
	replacement.unblock()

	select {
	case err := <-done:
		// The stale Unavailable must not be delivered as the caller's result; the replacement
		// stream's EOF is the terminal outcome.
		require.True(t, errors.Is(err, io.EOF), "got %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("RecvMsg did not return after the replacement stream answered")
	}
}

func TestRetryingStreamRetriesAndCommitsReplacement(t *testing.T) {
	t.Parallel()
	retriable := status.Error(codes.Unavailable, "try again")
	first := newControllableClientStream("first", retriable)
	first.unblock()
	replacement := newControllableClientStream("replacement", io.EOF)
	replacement.unblock()
	s := newTestRetryingStream(t, context.Background(), first)
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		return replacement, nil
	}

	err := s.RecvMsg(nil)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, s.getStream(), replacement, "the replacement stream becomes active")
	require.Equal(t, uint64(2), s.epoch)
}

func TestRetryingStreamExhaustingRetriesClosesStream(t *testing.T) {
	t.Parallel()
	retriable := status.Error(codes.Unavailable, "always failing")
	first := newControllableClientStream("first", retriable)
	first.unblock()
	s := newTestRetryingStream(t, context.Background(), first)
	redials := 0
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		redials++
		st := newControllableClientStream("retry", retriable)
		st.unblock()
		return st, nil
	}

	err := s.RecvMsg(nil)
	require.Error(t, err)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.True(t, s.isClosed(), "the stream closes once retries are exhausted")

	// One more read must not produce further attempts.
	redialsBefore := redials
	_ = s.RecvMsg(nil)
	require.Equal(t, redialsBefore, redials, "closed streams are never reactivated")
}

func TestRetryingStreamConcurrentRecvAfterCloseIsIdempotent(t *testing.T) {
	t.Parallel()
	hardErr := status.Error(codes.Internal, "terminal")
	first := newControllableClientStream("first", hardErr)
	first.unblock()
	s := newTestRetryingStream(t, context.Background(), first)
	redials := 0
	s.streamerCall = func(ctx context.Context) (grpc.ClientStream, error) {
		redials++
		return newControllableClientStream("retry", io.EOF), nil
	}

	// First read commits the non-retriable terminal error and closes the stream.
	require.ErrorIs(t, s.RecvMsg(nil), hardErr)
	require.True(t, s.isClosed())

	var wg sync.WaitGroup
	for range 25 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.ErrorIs(t, s.RecvMsg(nil), hardErr)
		}()
	}
	wg.Wait()
	require.Equal(t, 0, redials, "concurrent late reads never re-dial a closed stream")
}
