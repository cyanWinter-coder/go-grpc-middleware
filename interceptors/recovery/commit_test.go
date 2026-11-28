// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package recovery

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcMetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// mockServerStream records calls and can be configured to panic on an operation.
type mockServerStream struct {
	ctx context.Context

	mu           sync.Mutex
	headers      []grpcMetadata.MD
	sentHeaders  []grpcMetadata.MD
	trailers     []grpcMetadata.MD
	messages     []any
	sendPanic    bool
	recvPanic    bool
	headerPanic  bool
	trailerPanic bool
}

func (m *mockServerStream) SetHeader(md grpcMetadata.MD) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.headerPanic {
		panic("set-header boom")
	}
	m.headers = append(m.headers, md)
	return nil
}

func (m *mockServerStream) SendHeader(md grpcMetadata.MD) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sentHeaders = append(m.sentHeaders, md)
	return nil
}

func (m *mockServerStream) SetTrailer(md grpcMetadata.MD) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.trailerPanic {
		panic("set-trailer boom")
	}
	m.trailers = append(m.trailers, md)
}

func (m *mockServerStream) SendMsg(msg any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sendPanic {
		panic("send boom")
	}
	m.messages = append(m.messages, msg)
	return nil
}

func (m *mockServerStream) RecvMsg(msg any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recvPanic {
		panic("recv boom")
	}
	return nil
}

func (m *mockServerStream) Context() context.Context {
	if m.ctx == nil {
		return context.Background()
	}
	return m.ctx
}

func observingPolicy() (PanicPolicy, *[]PanicEvent) {
	var events []PanicEvent
	policy := PanicPolicyFunc(func(ctx context.Context, event PanicEvent) error {
		events = append(events, event)
		return status.Error(codes.Internal, "settled-by-policy")
	})
	return policy, &events
}

func newTestGuardedStream(m *mockServerStream) (*commitToken, *guardedServerStream) {
	token := newCommitToken()
	policy, _ := observingPolicy()
	g := newGuardedServerStream(m, token, policy, "/svc/method")
	return token, g
}

func TestCommitTokenSingleCommit(t *testing.T) {
	t.Parallel()
	token := newCommitToken()
	require.True(t, token.Active())

	require.True(t, token.tryCommit(), "first commit wins")
	require.Equal(t, commitCommitted, token.State())
	require.False(t, token.tryCommit(), "second commit is rejected")
	require.False(t, token.invalidate(errors.New("settled")), "invalidation after commit is rejected")
}

func TestCommitTokenInvalidationRejectsLateWrites(t *testing.T) {
	t.Parallel()
	token := newCommitToken()
	require.True(t, token.invalidate(errors.New("settled")), "first invalidation wins")
	require.False(t, token.Active())
	require.False(t, token.invalidate(errors.New("settled")), "repeated invalidation is a no-op")
	require.False(t, token.tryCommit(), "a settled token cannot be committed")
}

func TestStreamHandlerPanicSettlesOnce(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{}
	token := newCommitToken()
	policy, events := observingPolicy()
	g := newGuardedServerStream(mock, token, policy, "/svc/method")

	// The handler panics directly (not from inside a stream operation).
	err := g.settleHandler("handler boom")
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Len(t, *events, 1, "policy runs exactly once")
	require.Equal(t, PhaseHandler, (*events)[0].Phase)
	require.False(t, token.Active(), "token is invalidated")

	// A stream-level panic arriving afterwards must not settle a second time.
	err2 := g.settle(PhaseStream, "SendMsg", "late boom")
	require.Equal(t, err, err2, "the already committed error is returned")
	require.Len(t, *events, 1, "policy still ran exactly once")
}

func TestStreamSendPanicRollsBackAndSettles(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{}
	token := newCommitToken()
	policy, events := observingPolicy()
	g := newGuardedServerStream(mock, token, policy, "/svc/method")

	// A good header is checkpointed as the last known-good snapshot.
	require.NoError(t, g.SetHeader(grpcMetadata.Pairs("good", "1")))

	mock.sendPanic = true
	// The panicking write unwinds via a streamPanic after the RPC was settled exactly once.
	require.Panics(t, func() { _ = g.SendMsg("lost message") })
	require.Len(t, *events, 1)
	require.Equal(t, PhaseStream, (*events)[0].Phase)
	require.Equal(t, "SendMsg", (*events)[0].Operation)
	require.False(t, token.Active())

	// The pre-panic header survives in the rolled-back pending metadata.
	g.mu.Lock()
	require.Equal(t, []string{"1"}, g.header.Get("good"))
	g.mu.Unlock()

	// Late writes after settlement are rejected, never re-settling the RPC.
	require.ErrorIs(t, g.SendMsg("late"), ErrStreamInvalidated)
	require.Len(t, *events, 1)
}

func TestStreamSetHeaderPanicRollsBackToSnapshot(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{}
	token := newCommitToken()
	policy, events := observingPolicy()
	g := newGuardedServerStream(mock, token, policy, "/svc/method")

	require.NoError(t, g.SetHeader(grpcMetadata.Pairs("good", "1")))

	mock.headerPanic = true
	require.Panics(t, func() { _ = g.SetHeader(grpcMetadata.Pairs("partial", "2")) })
	require.Len(t, *events, 1)
	require.Equal(t, "SetHeader", (*events)[0].Operation)

	// The partial metadata is discarded; pending headers match the last good snapshot.
	g.mu.Lock()
	require.Empty(t, g.header.Get("partial"))
	require.Equal(t, []string{"1"}, g.header.Get("good"))
	g.mu.Unlock()
}

func TestLateWritesRejectedAfterInvalidation(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{}
	token := newCommitToken()
	policy, _ := observingPolicy()
	g := newGuardedServerStream(mock, token, policy, "/svc/method")

	require.True(t, token.invalidate(errors.New("settled")))

	err := g.SendMsg("late")
	require.ErrorIs(t, err, ErrStreamInvalidated)
	require.ErrorIs(t, g.SetHeader(grpcMetadata.Pairs("x", "y")), ErrStreamInvalidated)
	require.ErrorIs(t, g.RecvMsg(nil), ErrStreamInvalidated)

	g.SetTrailer(grpcMetadata.Pairs("x", "y")) // no return value; must not reach the mock
	require.Empty(t, mock.trailers, "late SetTrailer must not touch the underlying stream")
	require.Empty(t, mock.messages)

	g.mu.Lock()
	require.Equal(t, 4, g.snap.droppedWrites, "rejected writes are counted for observability")
	g.mu.Unlock()
}

func TestStreamInterceptorCommitsNormalResult(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{}
	token, g := newTestGuardedStream(mock)

	// Normal handler return: a message is sent and the handler exits without error.
	require.NoError(t, g.SendMsg("ok"))
	require.True(t, token.tryCommit())
	require.Equal(t, commitCommitted, token.State())
	require.Equal(t, []any{"ok"}, mock.messages)
}

func TestStreamPanicIsRecoveredByInterceptor(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{sendPanic: true}
	var events []PanicEvent
	policy := PanicPolicyFunc(func(ctx context.Context, event PanicEvent) error {
		events = append(events, event)
		return status.Error(codes.Internal, "settled")
	})
	interceptor := StreamServerInterceptor(WithPanicPolicy(policy))

	err := interceptor(nil, mock, &grpc.StreamServerInfo{FullMethod: "/svc/method"},
		func(srv any, stream grpc.ServerStream) error {
			return stream.SendMsg("boom-msg")
		})
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Len(t, events, 1, "the RPC settles exactly once")
	require.Equal(t, PhaseStream, events[0].Phase)
}

func TestCloseIsIdempotentOnToken(t *testing.T) {
	t.Parallel()
	// Repeated invalidation/close attempts never panic and never re-activate the token.
	token := newCommitToken()
	for i := 0; i < 3; i++ {
		_ = token.invalidate(errors.New("settled"))
	}
	require.False(t, token.Active())
	require.False(t, token.tryCommit())
}

func TestObserverFiresExactlyOnce(t *testing.T) {
	t.Parallel()
	var count int
	policy := PanicPolicyFunc(func(ctx context.Context, event PanicEvent) error {
		return errors.New("policy")
	})
	opts := evaluateOptions([]Option{
		WithPanicPolicy(policy),
		WithPanicObserver(func(event PanicEvent) { count++ }),
	})
	effective := opts.effectivePolicy()

	err := effective.Recover(context.Background(), PanicEvent{Phase: PhaseHandler, Panic: "x"})
	require.Error(t, err)
	err = effective.Recover(context.Background(), PanicEvent{Phase: PhaseStream, Panic: "y"})
	require.Error(t, err)
	require.Equal(t, 2, count, "observer fires once per Recover invocation")
}

func TestDefaultPolicyKeepsPanicErrorShape(t *testing.T) {
	t.Parallel()
	opts := evaluateOptions(nil)
	policy := opts.effectivePolicy()
	err := policy.Recover(context.Background(), PanicEvent{Phase: PhaseHandler, Panic: "boom"})
	var panicErr *PanicError
	require.ErrorAs(t, err, &panicErr)
	assert.Equal(t, "boom", panicErr.Panic)
	assert.NotEmpty(t, panicErr.Stack)
}

func TestConcurrentLateWritesAfterPanicAreAllRejected(t *testing.T) {
	t.Parallel()
	mock := &mockServerStream{sendPanic: true}
	token := newCommitToken()
	policy, events := observingPolicy()
	g := newGuardedServerStream(mock, token, policy, "/svc/method")

	// The first panicking write settles the RPC.
	require.Panics(t, func() { _ = g.SendMsg("initial") })
	require.False(t, token.Active())

	// A burst of late writes from many goroutines must all be rejected without touching the
	// underlying stream or settling again.
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := g.SendMsg("late")
			assert.ErrorIs(t, err, ErrStreamInvalidated)
		}()
	}
	wg.Wait()

	require.Len(t, *events, 1, "the policy still ran exactly once")
	require.Empty(t, mock.messages, "no late message reaches the underlying stream")
}
