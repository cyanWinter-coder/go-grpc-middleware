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

// fakeClientStream is a configurable grpc.ClientStream that records teardown.
type fakeClientStream struct {
	grpc.ClientStream
	ctx        context.Context
	recvErr    error
	sendErr    error
	closeErr   error
	closeCount int
	mu         sync.Mutex
}

func (f *fakeClientStream) Header() (grpcMetadata.MD, error) {
	return grpcMetadata.MD{}, nil
}

func (f *fakeClientStream) Trailer() grpcMetadata.MD {
	return grpcMetadata.MD{}
}

func (f *fakeClientStream) CloseSend() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeCount++
	return f.closeErr
}

func (f *fakeClientStream) Context() context.Context {
	return f.ctx
}

func (f *fakeClientStream) SendMsg(any) error {
	return f.sendErr
}

func (f *fakeClientStream) RecvMsg(any) error {
	return f.recvErr
}

func (f *fakeClientStream) closes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeCount
}

// attemptEvents records the paired start/end callbacks of an AttemptCallback.
type attemptEvents struct {
	mu     sync.Mutex
	starts []uint
	ends   []uint
}

func (a *attemptEvents) callback() AttemptCallback {
	return AttemptCallback{
		OnAttemptStart: func(_ context.Context, attempt uint) {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.starts = append(a.starts, attempt)
		},
		OnAttemptEnd: func(_ context.Context, attempt uint, _ error) {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.ends = append(a.ends, attempt)
		},
	}
}

func (a *attemptEvents) snapshot() ([]uint, []uint) {
	a.mu.Lock()
	defer a.mu.Unlock()
	starts := append([]uint(nil), a.starts...)
	ends := append([]uint(nil), a.ends...)
	return starts, ends
}

func TestNestedUnaryRetriesShareParentBudget(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	totalCalls := 0
	// Terminal invoker, shared by every layer of the chain.
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		totalCalls++
		return retriableErr
	}

	outer := UnaryClientInterceptor(WithCodes(codes.Unavailable), WithMax(3), WithBackoff(BackoffLinear(0)))
	inner := UnaryClientInterceptor(WithCodes(codes.Unavailable), WithMax(4), WithBackoff(BackoffLinear(0)))

	// Build the chain manually: outer wraps inner wraps the terminal invoker.
	chained := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return outer(ctx, method, req, reply, cc,
			func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				return inner(ctx, method, req, reply, cc, invoker, opts...)
			}, opts...)
	}

	err := chained(t.Context(), "/test/nested", nil, nil, nil)
	require.ErrorIs(t, err, retriableErr)
	// Without a shared budget the layers would produce 3 * 4 = 12 attempts.
	// The shared parent budget must cap the whole logical call at 3.
	require.Equal(t, 3, totalCalls, "nested retries must share the parent call budget, not multiply it")
}

func TestNestedUnaryWithInnerMaxOneStillExecutesInitialAttempt(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	totalCalls := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		totalCalls++
		return retriableErr
	}

	// The inner layer never retries on its own; the outer layer drives all retries.
	outer := UnaryClientInterceptor(WithCodes(codes.Unavailable), WithMax(3), WithBackoff(BackoffLinear(0)))
	inner := UnaryClientInterceptor(WithCodes(codes.Unavailable), WithMax(1), WithBackoff(BackoffLinear(0)))
	chained := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return outer(ctx, method, req, reply, cc,
			func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				return inner(ctx, method, req, reply, cc, invoker, opts...)
			}, opts...)
	}

	err := chained(t.Context(), "/test/nested/max-one", nil, nil, nil)
	require.ErrorIs(t, err, retriableErr)
	require.Equal(t, 3, totalCalls,
		"the initial attempt of every layer is free; the inner layer must not block outer retries")
}

func TestNestedInnerRetriesAreCappedByOuterBudget(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	totalCalls := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		totalCalls++
		return retriableErr
	}

	// Outer allows four attempts (three retry slots); the inner layer wants to
	// retry more aggressively but must not exceed the outer capacity.
	outer := UnaryClientInterceptor(WithCodes(codes.Unavailable), WithMax(4), WithBackoff(BackoffLinear(0)))
	inner := UnaryClientInterceptor(WithCodes(codes.Unavailable), WithMax(10), WithBackoff(BackoffLinear(0)))
	chained := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return outer(ctx, method, req, reply, cc,
			func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				return inner(ctx, method, req, reply, cc, invoker, opts...)
			}, opts...)
	}

	err := chained(t.Context(), "/test/nested/capped", nil, nil, nil)
	require.ErrorIs(t, err, retriableErr)
	require.Equal(t, 4, totalCalls, "inner retries draw from, and are capped by, the outer budget")
}

func TestNestedStreamRetriesShareParentBudget(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	totalStreams := 0
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		totalStreams++
		return &fakeClientStream{ctx: ctx, recvErr: retriableErr}, nil
	}

	outer := StreamClientInterceptor(WithCodes(codes.Unavailable), WithMax(3), WithBackoff(BackoffLinear(0)))
	inner := StreamClientInterceptor(WithCodes(codes.Unavailable), WithMax(4), WithBackoff(BackoffLinear(0)))
	chained := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return outer(ctx, desc, cc, method,
			func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
				return inner(ctx, desc, cc, method, streamer, opts...)
			}, opts...)
	}

	clientStream, err := chained(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/nested/stream")
	require.NoError(t, err)

	err = clientStream.RecvMsg(nil)
	require.ErrorIs(t, err, retriableErr)
	require.Equal(t, 3, totalStreams, "nested stream retries must draw from the shared parent budget")
}

func TestAttemptCallbacksArePaired_Unary(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	calls := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		calls++
		if calls < 3 {
			return retriableErr
		}
		return nil
	}
	events := &attemptEvents{}
	interceptor := UnaryClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(3),
		WithBackoff(BackoffLinear(0)),
		WithAttemptCallback(events.callback()),
	)

	require.NoError(t, interceptor(t.Context(), "/test/paired", nil, nil, nil, invoker))

	starts, ends := events.snapshot()
	require.Equal(t, []uint{0, 1, 2}, starts)
	require.Equal(t, []uint{0, 1, 2}, ends, "every started attempt must end exactly once")
}

func TestAttemptCallbacksArePaired_StreamEstablishmentFailure(t *testing.T) {
	t.Parallel()

	establishmentErr := status.Error(codes.Unavailable, "cannot dial")
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, establishmentErr
	}
	events := &attemptEvents{}
	interceptor := StreamClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(3),
		WithBackoff(BackoffLinear(0)),
		WithAttemptCallback(events.callback()),
	)

	_, err := interceptor(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/establish", streamer)
	require.ErrorIs(t, err, establishmentErr)

	starts, ends := events.snapshot()
	require.Len(t, starts, 3)
	require.Equal(t, starts, ends, "failed establishment attempts must still end in pairs")
}

func TestAttemptCallbacksArePaired_StreamRetryAndClose(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "recv boom")
	streams := make([]*fakeClientStream, 0, 3)
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		cs := &fakeClientStream{ctx: ctx, recvErr: retriableErr}
		streams = append(streams, cs)
		return cs, nil
	}
	events := &attemptEvents{}
	interceptor := StreamClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(3),
		WithBackoff(BackoffLinear(0)),
		WithAttemptCallback(events.callback()),
	)

	clientStream, err := interceptor(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/stream", streamer)
	require.NoError(t, err)
	require.ErrorIs(t, clientStream.RecvMsg(nil), retriableErr)

	starts, ends := events.snapshot()
	require.Len(t, starts, 3, "one initial attempt plus two retries")
	require.Equal(t, starts, ends, "every stream attempt must end exactly once")

	// Every stream replaced by a retry must have been closed exactly once.
	require.Len(t, streams, 3)
	for i, cs := range streams[:2] {
		require.Equal(t, 1, cs.closes(), "replaced stream %d must be closed once", i)
	}
}

func TestFailedStreamResendClosesTheFreshStream(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "recv boom")
	first := &fakeClientStream{ctx: context.Background(), recvErr: retriableErr}
	failingResend := &fakeClientStream{ctx: context.Background(), recvErr: retriableErr, sendErr: status.Error(codes.Internal, "send boom")}
	created := 0
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		created++
		if created == 1 {
			return first, nil
		}
		return failingResend, nil
	}
	interceptor := StreamClientInterceptor(
		WithRetriable(func(err error) bool {
			// Both the receive failure and the resend failure are retriable.
			return status.Code(err) == codes.Unavailable || status.Code(err) == codes.Internal
		}),
		WithMax(3),
		WithBackoff(BackoffLinear(0)),
	)

	clientStream, err := interceptor(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/resend", streamer)
	require.NoError(t, err)
	require.NoError(t, clientStream.SendMsg("buffered message"))

	err = clientStream.RecvMsg(nil)
	require.Error(t, err)
	require.Equal(t, 3, created, "all attempts are consumed before giving up")
	require.Equal(t, 2, failingResend.closes(),
		"a stream whose buffered resend fails must be closed instead of leaking a connection")
}

func TestContextCancellationStopsUnaryRetriesAndBackoff(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	calls := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		calls++
		return retriableErr
	}
	interceptor := UnaryClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(100),
		WithBackoff(BackoffLinear(time.Hour)),
	)

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := interceptor(ctx, "/test/cancel", nil, nil, nil, invoker)
	require.Error(t, err)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Less(t, time.Since(start), time.Second, "cancellation must interrupt the backoff immediately")
	require.Equal(t, 1, calls, "no further attempt may start after cancellation")
}

func TestContextCancellationStopsStreamRetriesAndBackoff(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	created := 0
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		created++
		return &fakeClientStream{ctx: ctx, recvErr: retriableErr}, nil
	}
	interceptor := StreamClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(100),
		WithBackoff(BackoffLinear(time.Hour)),
	)

	ctx, cancel := context.WithCancel(t.Context())
	clientStream, err := interceptor(ctx, &grpc.StreamDesc{ServerStreams: true}, nil, "/test/stream/cancel", streamer)
	require.NoError(t, err)

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err = clientStream.RecvMsg(nil)
	require.Error(t, err)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Less(t, time.Since(start), time.Second, "cancellation must interrupt stream backoff immediately")
	require.Equal(t, 1, created, "no replacement stream may be created after cancellation")
}

func TestZeroBackoffStillRespectsCancellation(t *testing.T) {
	t.Parallel()

	// A zero-duration backoff used to skip the context check entirely, allowing
	// one extra attempt after the parent context was cancelled.
	retriableErr := status.Error(codes.Unavailable, "boom")
	calls := 0
	invoker := func(ctx context.Context, _ string, _ any, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		calls++
		if calls == 1 {
			return retriableErr
		}
		return nil
	}
	interceptor := UnaryClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(5),
		WithBackoff(BackoffLinear(0)),
	)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := interceptor(ctx, "/test/zero-backoff", nil, nil, nil, invoker)
	require.Error(t, err)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Equal(t, 0, calls, "the first attempt must not start on an already cancelled context")
}

func TestDisabledRetryBypassesLifecycleAndBudget(t *testing.T) {
	t.Parallel()

	calls := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		calls++
		return nil
	}
	events := &attemptEvents{}
	interceptor := UnaryClientInterceptor(WithMax(0), WithAttemptCallback(events.callback()))

	require.NoError(t, interceptor(t.Context(), "/test/disabled", nil, nil, nil, invoker))
	require.Equal(t, 1, calls, "non-retrying calls pass through untouched")
	starts, ends := events.snapshot()
	assert.Empty(t, starts)
	assert.Empty(t, ends, "no attempt callbacks run when retry is disabled")
}

func TestStreamRetryDoesNotDuplicateAttemptHeader(t *testing.T) {
	t.Parallel()

	// The retry header is set with Set (overwrite), so a replayed context must
	// never carry multiple x-retry-attempt values.
	retriableErr := status.Error(codes.Unavailable, "boom")
	seen := make([][]string, 0, 3)
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		md, _ := grpcMetadata.FromOutgoingContext(ctx)
		seen = append(seen, md.Get(AttemptMetadataKey))
		return &fakeClientStream{ctx: ctx, recvErr: retriableErr}, nil
	}
	interceptor := StreamClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(3),
		WithBackoff(BackoffLinear(0)),
	)

	clientStream, err := interceptor(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/header", streamer)
	require.NoError(t, err)
	require.ErrorIs(t, clientStream.RecvMsg(nil), retriableErr)

	require.Len(t, seen, 3)
	assert.Empty(t, seen[0], "initial attempt carries no retry header")
	assert.Equal(t, []string{"1"}, seen[1])
	assert.Equal(t, []string{"2"}, seen[2], "each retry carries exactly one header value, never duplicates")
}

func TestStreamContextReflectsCurrentAttemptAfterBudgetedRetry(t *testing.T) {
	t.Parallel()

	type streamContextKey struct{}
	const maxAttempts = 50

	attempts := 0
	recvErr := status.Error(codes.Unavailable, "retry stream")
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		attempts++
		return &fakeClientStream{
			ctx:     context.WithValue(ctx, streamContextKey{}, attempts),
			recvErr: recvErr,
		}, nil
	}
	interceptor := StreamClientInterceptor(WithMax(maxAttempts), WithBackoff(BackoffLinear(0)))

	stream, err := interceptor(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/stream/ctx", streamer)
	require.NoError(t, err)
	require.Equal(t, 1, stream.Context().Value(streamContextKey{}))

	err = stream.RecvMsg(nil)
	require.ErrorIs(t, err, recvErr)
	require.Equal(t, maxAttempts, attempts)
	require.Equal(t, maxAttempts, stream.Context().Value(streamContextKey{}),
		"the exposed stream context must always point at the current attempt")
}

func TestRetriableStreamErrorEndsWithLastErrorNotEOF(t *testing.T) {
	t.Parallel()

	retriableErr := status.Error(codes.Unavailable, "boom")
	var streamer grpc.Streamer = func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		return &fakeClientStream{ctx: ctx, recvErr: retriableErr}, nil
	}
	interceptor := StreamClientInterceptor(
		WithCodes(codes.Unavailable),
		WithMax(2),
		WithBackoff(BackoffLinear(0)),
	)

	stream, err := interceptor(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, "/test/err", streamer)
	require.NoError(t, err)
	err = stream.RecvMsg(nil)
	require.ErrorIs(t, err, retriableErr)
	require.False(t, errors.Is(err, io.EOF))
}
