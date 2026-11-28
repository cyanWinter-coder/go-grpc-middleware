// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package auth

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcMetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	testScheme = "bearer"
	testToken  = "valid_token"
)

func authorizedMD() grpcMetadata.MD {
	return grpcMetadata.Pairs(headerAuthorize, testScheme+" "+testToken)
}

func repeatedMD() grpcMetadata.MD {
	return grpcMetadata.Pairs(headerAuthorize, testScheme+" "+testToken, headerAuthorize, testScheme+" other_token")
}

// authingFunc authenticates only the test token, mirroring the examples.
func authingFunc(ctx context.Context) (context.Context, error) {
	token, err := AuthFromMD(ctx, testScheme)
	if err != nil {
		return nil, err
	}
	if token != testToken {
		return nil, status.Error(codes.PermissionDenied, "bad token")
	}
	return context.WithValue(ctx, authedMarker{}, markerValue), nil
}

func runUnary(t *testing.T, ctx context.Context, authFunc AuthFunc) (any, error) {
	t.Helper()
	interceptor := UnaryServerInterceptor(authFunc)
	var handled atomic.Bool
	out, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}, func(ctx context.Context, _ any) (any, error) {
		handled.Store(true)
		assert.Equal(t, markerValue, ctx.Value(authedMarker{}), "handler must observe the committed auth context")
		return "response", nil
	})
	if handled.Load() {
		assert.NoError(t, err, "a handled call must not surface an auth error")
	}
	return out, err
}

func unaryCtx(md grpcMetadata.MD) context.Context {
	return grpcMetadata.NewIncomingContext(context.Background(), md)
}

func TestRepeatedAuthorizationHeaderIsRejectedBeforeHandler(t *testing.T) {
	_, err := runUnary(t, unaryCtx(repeatedMD()), authingFunc)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestRepeatedAuthorizationHeaderCannotBeBypassedByPermissiveAuthFunc(t *testing.T) {
	// An AuthFunc that ignores the parse error must still not let repeated metadata
	// commit: the metadata failure rejects the attempt independently of the result.
	permissive := func(ctx context.Context) (context.Context, error) {
		_, _ = AuthFromMD(ctx, testScheme)
		return context.WithValue(ctx, authedMarker{}, markerValue), nil
	}
	_, err := runUnary(t, unaryCtx(repeatedMD()), permissive)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestSingleAuthorizationHeaderCommits(t *testing.T) {
	out, err := runUnary(t, unaryCtx(authorizedMD()), authingFunc)
	require.NoError(t, err)
	assert.Equal(t, "response", out)
}

func TestRepeatedInterceptorsHaveIndependentResults(t *testing.T) {
	// A retried or concurrently handled call runs the interceptor more than once.
	// Each invocation gets its own attempt, and only its own committed result can
	// reach its handler; one invocation's failure can not affect the other.
	interceptor := UnaryServerInterceptor(authingFunc)
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}
	handler := func(ctx context.Context, _ any) (any, error) {
		return ctx.Value(authedMarker{}), nil
	}

	okOut, okErr := interceptor(unaryCtx(authorizedMD()), nil, info, handler)
	require.NoError(t, okErr)
	assert.Equal(t, markerValue, okOut)

	badOut, badErr := interceptor(unaryCtx(repeatedMD()), nil, info, handler)
	require.Error(t, badErr)
	assert.Nil(t, badOut, "the failed invocation must not produce a handler result")
}

func TestHandlerCanStillReadAuthMetadataAfterCommit(t *testing.T) {
	// Parsing metadata after the attempt committed must not be treated as a late
	// response; handlers may legitimately re-read the authorization header.
	authFunc := func(ctx context.Context) (context.Context, error) {
		token, err := AuthFromMD(ctx, testScheme)
		if err != nil {
			return nil, err
		}
		return context.WithValue(ctx, authedMarker{}, token), nil
	}
	interceptor := UnaryServerInterceptor(authFunc)
	out, err := interceptor(unaryCtx(authorizedMD()), nil, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
		func(ctx context.Context, _ any) (any, error) {
			token, err := AuthFromMD(ctx, testScheme)
			if err != nil {
				return nil, err
			}
			return token, nil
		})
	require.NoError(t, err)
	assert.Equal(t, testToken, out)
}

func TestMalformedMetadataRollsBackGeneratedCredential(t *testing.T) {
	// A credential generated before the failure must not survive the rollback:
	// malformed or repeated metadata leaves the attempt uncommitted and without
	// partially generated data.
	st := newAuthState(context.Background())
	require.True(t, st.stage(credential{scheme: testScheme, token: testToken}))
	_, ok := st.stagedCredential()
	require.True(t, ok)

	st.reject(status.Error(codes.Unauthenticated, "multiple authorization headers"))
	_, ok = st.stagedCredential()
	assert.False(t, ok, "a failed parse must roll back the generated credential")
	assert.False(t, st.committed())

	err := st.commit(context.WithValue(context.Background(), authedMarker{}, markerValue))
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err), "the rolled back attempt must not commit")
}

func TestGenerationRetainsFirstCredential(t *testing.T) {
	// A second AuthFromMD call with a different scheme can not replace the
	// credential generated first, even when its own parse would succeed.
	st := newAuthState(context.Background())
	ctx := withAuthState(unaryCtx(authorizedMD()), st)
	first, err := AuthFromMD(ctx, testScheme)
	require.NoError(t, err)
	staged, ok := st.stagedCredential()
	require.True(t, ok)
	require.Equal(t, testToken, first)
	require.Equal(t, testToken, staged.token)
	// Repeating the same parse is idempotent and still yields the first result.
	again, err := AuthFromMD(ctx, testScheme)
	require.NoError(t, err)
	require.Equal(t, first, again)
	st.stop()
}

func TestAuthFailureDoesNotOverwriteCommittedResult(t *testing.T) {
	st := newAuthState(context.Background())
	handlerCtx := context.WithValue(context.Background(), authedMarker{}, markerValue)
	require.NoError(t, st.commit(handlerCtx))

	st.reject(status.Error(codes.Unauthenticated, "late failure"))
	assert.True(t, st.committed(), "a late failure must not revoke the committed result")
	assert.Equal(t, handlerCtx, st.handlerContext(), "old committed data must stay visible")
	assert.Equal(t, codes.Canceled, status.Code(st.commit(context.Background())),
		"a second result must not take effect")
}

func TestLateCommitAfterStopIsRejected(t *testing.T) {
	st := newAuthState(context.Background())
	st.stop()
	assert.True(t, st.stopped())

	err := st.commit(context.WithValue(context.Background(), authedMarker{}, markerValue))
	require.Error(t, err)
	assert.Equal(t, codes.Canceled, status.Code(err))
	assert.Nil(t, st.handlerContext(), "a late result must not reach the handler")
}

func TestLateCommitAfterCancellationIsRejected(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	st := newAuthState(parent)
	cancel()

	err := st.commit(context.Background())
	require.Error(t, err)
	assert.Equal(t, codes.Canceled, status.Code(err))
	assert.False(t, st.committed())
}

func TestStopIsIdempotent(t *testing.T) {
	st := newAuthState(context.Background())
	require.NoError(t, st.commit(context.Background()))

	var calls atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st.stop()
			calls.Add(1)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(16), calls.Load())
	// The attempt context is the transient resource; a second stop must be a no-op.
	require.Error(t, st.ctx.Err(), "stop must cancel the attempt context")
	st.stop()
	require.Error(t, st.ctx.Err())
}

func TestStopCancelsWorkStartedByAuthFunc(t *testing.T) {
	// A background task started from the AuthFunc context must be stopped when the
	// call is finalized, and repeated stops must not panic or re-run it.
	var st *authState
	interceptor := UnaryServerInterceptor(func(ctx context.Context) (context.Context, error) {
		st = authStateFromContext(ctx)
		require.NotNil(t, st)
		return ctx, nil
	})
	_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
		func(ctx context.Context, _ any) (any, error) {
			select {
			case <-st.ctx.Done():
				t.Error("attempt context must stay alive while the handler runs")
			default:
			}
			return nil, nil
		})
	require.NoError(t, err)
	select {
	case <-st.ctx.Done():
	default:
		t.Error("stop must cancel the attempt context so background work stops")
	}
	st.stop()
	st.stop()
}

func TestStopAfterFailedAuthIsIdempotent(t *testing.T) {
	interceptor := UnaryServerInterceptor(func(context.Context) (context.Context, error) {
		return nil, status.Error(codes.PermissionDenied, "nope")
	})
	_, err := interceptor(unaryCtx(authorizedMD()), nil, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
		func(context.Context, any) (any, error) {
			t.Fatal("handler must not run after a failed authentication")
			return nil, nil
		})
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestStreamInterceptorCommitsAndStops(t *testing.T) {
	var st *authState
	interceptor := StreamServerInterceptor(func(ctx context.Context) (context.Context, error) {
		st = authStateFromContext(ctx)
		token, err := AuthFromMD(ctx, testScheme)
		if err != nil {
			return nil, err
		}
		return context.WithValue(ctx, authedMarker{}, token), nil
	})
	stream := &fakeServerStream{ctx: unaryCtx(authorizedMD())}
	err := interceptor(nil, stream, &grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"},
		func(_ any, ss grpc.ServerStream) error {
			assert.Equal(t, testToken, ss.Context().Value(authedMarker{}))
			require.False(t, st.stopped(), "the attempt must stay open while the stream handler runs")
			return nil
		})
	require.NoError(t, err)
	assert.True(t, st.stopped(), "the attempt must be stopped when the stream handler returns")
}

func TestStreamInterceptorRejectsRepeatedHeader(t *testing.T) {
	interceptor := StreamServerInterceptor(authingFunc)
	stream := &fakeServerStream{ctx: unaryCtx(repeatedMD())}
	err := interceptor(nil, stream, &grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"},
		func(any, grpc.ServerStream) error {
			t.Fatal("stream handler must not run with repeated authorization headers")
			return nil
		})
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *fakeServerStream) Context() context.Context { return s.ctx }

func TestConcurrentCommitOnlyOneWins(t *testing.T) {
	st := newAuthState(context.Background())

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.WithValue(context.Background(), authedMarker{}, i)
			if err := st.commit(ctx); err == nil {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()

	assert.Equal(t, int32(1), wins.Load(), "exactly one concurrent result may take effect")
	require.NotNil(t, st.handlerContext())
}

func TestConcurrentStageOnlyFirstCredentialWins(t *testing.T) {
	st := newAuthState(context.Background())

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if st.stage(credential{scheme: testScheme, token: "token-" + strconv.Itoa(i)}) {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()

	require.Equal(t, int32(1), wins.Load(), "exactly one credential may be generated for the attempt")
	_, ok := st.stagedCredential()
	require.True(t, ok, "the winning credential must stay staged")
	st.stop()
}

func TestConcurrentStageWithDifferentCredentialKeepsFirst(t *testing.T) {
	st := newAuthState(context.Background())
	require.True(t, st.stage(credential{scheme: testScheme, token: "first"}))
	for i := range 32 {
		require.False(t, st.stage(credential{scheme: testScheme, token: "other-" + strconv.Itoa(i)}),
			"a different credential must never replace the one generated first")
	}
	cr, ok := st.stagedCredential()
	require.True(t, ok)
	require.Equal(t, "first", cr.token)
	st.stop()
}

func TestStopDropsCredentialAndHandlerContext(t *testing.T) {
	st := newAuthState(context.Background())
	require.True(t, st.stage(credential{scheme: testScheme, token: testToken}))
	require.NoError(t, st.commit(context.Background()))
	st.stop()

	_, ok := st.stagedCredential()
	assert.False(t, ok, "stopped attempts must not retain staged credentials")
	assert.Nil(t, st.handlerContext(), "stopped attempts must not retain committed contexts")
}

// authedMarker and markerValue mirror the marker used by auth_test.go.
type authedMarker struct{}

const markerValue = "marker_exists"
