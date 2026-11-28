// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package recovery_test

import (
	"context"
	"io"
	"sync/atomic"
	"testing"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/testing/testpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcMetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// panicPolicyService panics either from a stream operation or directly from the handler.
type panicPolicyService struct {
	testpb.TestServiceServer
	streamPanic       bool
	handlerPanic      bool
	injectStreamPanic atomic.Bool
}

// panickingStream makes the first SendMsg panic from inside the stream operation.
type panickingStream struct {
	grpc.ServerStream
	panicked bool
}

func (p *panickingStream) SendMsg(m any) error {
	if !p.panicked {
		p.panicked = true
		panic("stream send boom")
	}
	return p.ServerStream.SendMsg(m)
}

func (s *panicPolicyService) PingList(ping *testpb.PingListRequest, stream testpb.TestService_PingListServer) error {
	// A successful header establishes a known-good snapshot before the panic.
	if err := stream.SetHeader(grpcMetadata.Pairs("good-header", "kept")); err != nil {
		return err
	}
	if s.handlerPanic {
		panic("handler level boom")
	}
	if s.streamPanic {
		// The first SendMsg panics inside the guarded stream operation via panickingStream.
		if err := stream.Send(&testpb.PingListResponse{Value: "first"}); err != nil {
			return err
		}
	}
	return s.TestServiceServer.PingList(ping, stream)
}

// panicInStreamInterceptor injects panickingStream below the recovery interceptor, only while
// the test has armed panic injection on the service.
func panicInStreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if ps, ok := srv.(*panicPolicyService); ok && ps.injectStreamPanic.Load() {
		return handler(srv, &panickingStream{ServerStream: ss})
	}
	return handler(srv, ss)
}

func newGuardedServer(t *testing.T, svc testpb.TestServiceServer, observer recovery.PanicObserver) *testpb.InterceptorTestSuite {
	t.Helper()
	policy := recovery.PanicPolicyFunc(func(ctx context.Context, event recovery.PanicEvent) error {
		if observer != nil {
			observer(event)
		}
		return status.Errorf(codes.Internal, "committed once: %v", event.Phase)
	})
	// The panic-injecting wrapper runs outermost, so its panicking SendMsg is invoked *through*
	// the recovery guard that directly wraps the gRPC stream. Recovery therefore observes the
	// panic as a stream-phase event and still produces the terminal status.
	suite := &testpb.InterceptorTestSuite{
		TestService: svc,
		ServerOpts: []grpc.ServerOption{
			grpc.ChainStreamInterceptor(
				panicInStreamInterceptor,
				recovery.StreamServerInterceptor(recovery.WithPanicPolicy(policy)),
			),
			grpc.ChainUnaryInterceptor(
				recovery.UnaryServerInterceptor(recovery.WithPanicPolicy(policy)),
			),
		},
	}
	suite.SetT(t)
	suite.SetupSuite()
	t.Cleanup(suite.TearDownSuite)
	return suite
}

func TestIntegration_StreamPanicCommitsOnce(t *testing.T) {
	svc := &panicPolicyService{TestServiceServer: &testpb.TestPingService{}, streamPanic: true}
	svc.injectStreamPanic.Store(true)
	var observed []recovery.PanicEvent
	suite := newGuardedServer(t, svc, func(event recovery.PanicEvent) {
		observed = append(observed, event)
	})

	stream, err := suite.Client.PingList(suite.SimpleCtx(), testpb.GoodPingList)
	require.NoError(t, err)

	// The first write panics inside the guarded SendMsg, so no message reaches the client and
	// the committed policy error is the RPC's single terminal status.
	_, rerr := stream.Recv()
	require.Error(t, rerr)
	require.Equal(t, codes.Internal, status.Code(rerr))

	require.Len(t, observed, 1, "the panic is observed exactly once")
	require.Equal(t, recovery.PhaseStream, observed[0].Phase)
	require.NotEmpty(t, observed[0].Stack, "a stack trace is captured for observability")
	require.Equal(t, "SendMsg", observed[0].Operation)
}

func TestIntegration_HandlerPanicCommitsOnce(t *testing.T) {
	svc := &panicPolicyService{TestServiceServer: &testpb.TestPingService{}, handlerPanic: true}
	var observed []recovery.PanicEvent
	suite := newGuardedServer(t, svc, func(event recovery.PanicEvent) {
		observed = append(observed, event)
	})

	stream, err := suite.Client.PingList(suite.SimpleCtx(), testpb.GoodPingList)
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err))

	require.Len(t, observed, 1)
	require.Equal(t, recovery.PhaseHandler, observed[0].Phase)
}

func TestIntegration_UnaryGuardedPanicCommitsOnce(t *testing.T) {
	var observed []recovery.PanicEvent
	policy := recovery.PanicPolicyFunc(func(ctx context.Context, event recovery.PanicEvent) error {
		observed = append(observed, event)
		return status.Error(codes.Internal, "unary settled")
	})
	svc := &recoveryAssertService{TestServiceServer: &testpb.TestPingService{}}
	suite := &testpb.InterceptorTestSuite{
		TestService: svc,
		ServerOpts: []grpc.ServerOption{
			grpc.UnaryInterceptor(recovery.UnaryServerInterceptor(recovery.WithPanicPolicy(policy))),
			grpc.StreamInterceptor(recovery.StreamServerInterceptor(recovery.WithPanicPolicy(policy))),
		},
	}
	suite.SetT(t)
	suite.SetupSuite()
	t.Cleanup(suite.TearDownSuite)

	out, err := suite.Client.Ping(suite.SimpleCtx(), &testpb.PingRequest{Value: "panic"})
	require.Error(t, err)
	require.Nil(t, out)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Len(t, observed, 1)
	require.Equal(t, recovery.PhaseHandler, observed[0].Phase)
}

func TestIntegration_DefaultInterceptorStillRecoversWithoutPolicy(t *testing.T) {
	// Backwards compatibility: no policy configured means the original PanicError shape.
	svc := &recoveryAssertService{TestServiceServer: &testpb.TestPingService{}}
	suite := &testpb.InterceptorTestSuite{
		TestService: svc,
		ServerOpts: []grpc.ServerOption{
			grpc.StreamInterceptor(recovery.StreamServerInterceptor()),
			grpc.UnaryInterceptor(recovery.UnaryServerInterceptor()),
		},
	}
	suite.SetT(t)
	suite.SetupSuite()
	t.Cleanup(suite.TearDownSuite)

	_, err := suite.Client.Ping(suite.SimpleCtx(), &testpb.PingRequest{Value: "panic"})
	require.Error(t, err)
	require.Equal(t, codes.Unknown, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "panic caught")
}

func TestIntegration_NormalStreamUnaffectedByGuard(t *testing.T) {
	svc := &panicPolicyService{TestServiceServer: &testpb.TestPingService{}}
	suite := newGuardedServer(t, svc, nil)

	stream, err := suite.Client.PingList(suite.SimpleCtx(), testpb.GoodPingList)
	require.NoError(t, err)
	count := 0
	for {
		pong, rerr := stream.Recv()
		if rerr != nil {
			require.ErrorIs(t, rerr, io.EOF)
			break
		}
		require.NotNil(t, pong)
		count++
	}
	require.Equal(t, testpb.ListResponseCount, count, "normal streaming still delivers every message")
}
