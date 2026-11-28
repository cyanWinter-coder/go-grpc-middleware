// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/timeout"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/testing/testpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// blockingPingService sleeps until released or its context is done, so the
// interceptor lifecycle can be observed on a real transport.
type blockingPingService struct {
	testpb.TestPingService

	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func newBlockingPingService() *blockingPingService {
	return &blockingPingService{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (s *blockingPingService) Ping(ctx context.Context, req *testpb.PingRequest) (*testpb.PingResponse, error) {
	s.calls.Add(1)
	select {
	case s.started <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
		return &testpb.PingResponse{Value: req.Value}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func startServer(t *testing.T, service testpb.TestServiceServer, serverOpts ...grpc.ServerOption) *testpb.InterceptorTestSuite {
	t.Helper()
	suite := &testpb.InterceptorTestSuite{
		TestService: service,
		ServerOpts:  serverOpts,
	}
	suite.SetT(t)
	suite.SetupSuite()
	t.Cleanup(suite.TearDownSuite)
	return suite
}

func TestUnaryServerInterceptorTimesOut(t *testing.T) {
	svc := newBlockingPingService()
	suite := startServer(t, svc,
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptor(50*time.Millisecond)),
	)

	resp, err := suite.Client.Ping(context.Background(), &testpb.PingRequest{Value: "v"})
	assert.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.DeadlineExceeded, st.Code())
}

func TestUnaryServerInterceptorPassesThroughBusinessError(t *testing.T) {
	suite := startServer(t, &testpb.TestPingService{},
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptor(time.Second)),
	)

	_, err := suite.Client.PingError(context.Background(),
		&testpb.PingErrorRequest{ErrorCodeReturned: uint32(codes.FailedPrecondition)})
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, st.Code())
}

func TestUnaryServerInterceptorClientCancellationWins(t *testing.T) {
	svc := newBlockingPingService()
	suite := startServer(t, svc,
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptor(time.Minute)),
	)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := suite.Client.Ping(ctx, &testpb.PingRequest{})
		errCh <- err
	}()

	select {
	case <-svc.started:
	case <-time.After(time.Second):
		t.Fatal("handler never started")
	}
	cancel()

	select {
	case err := <-errCh:
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Canceled, st.Code())
	case <-time.After(time.Second):
		t.Fatal("canceled call did not return")
	}
}

func TestUnaryServerInterceptorSuccessAfterShortHandler(t *testing.T) {
	suite := startServer(t, &testpb.TestPingService{},
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptor(time.Second)),
	)

	resp, err := suite.Client.Ping(context.Background(), &testpb.PingRequest{Value: "echo"})
	require.NoError(t, err)
	assert.Equal(t, "echo", resp.Value)
}

func TestUnaryServerInterceptorManagerRejectsAfterShutdown(t *testing.T) {
	mgr := timeout.NewManager()
	suite := startServer(t, &testpb.TestPingService{},
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptorWithManager(mgr, time.Second)),
	)

	require.NoError(t, mgr.Close())

	_, err := suite.Client.Ping(context.Background(), &testpb.PingRequest{})
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unavailable, st.Code())
}

func TestUnaryServerInterceptorManagerShutdownDrainsInFlight(t *testing.T) {
	svc := newBlockingPingService()
	mgr := timeout.NewManager()
	suite := startServer(t, svc,
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptorWithManager(mgr, time.Minute)),
	)

	errCh := make(chan error, 1)
	go func() {
		_, err := suite.Client.Ping(context.Background(), &testpb.PingRequest{})
		errCh <- err
	}()
	select {
	case <-svc.started:
	case <-time.After(time.Second):
		t.Fatal("handler never started")
	}
	// Wait until the call has been registered with the manager so Shutdown
	// observes it as in flight instead of racing registration.
	require.Eventually(t, func() bool { return mgr.InFlight() == 1 }, time.Second, time.Millisecond)

	// Shutdown signals the in-flight call through its context and then waits
	// for it to settle, rather than letting it run to completion.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, mgr.Shutdown(ctx))
	require.Eventually(t, func() bool { return mgr.InFlight() == 0 }, time.Second, time.Millisecond)

	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("call did not finish after shutdown")
	}
}

func TestUnaryServerInterceptorManagerCoalescesDuplicateRequests(t *testing.T) {
	svc := newBlockingPingService()
	mgr := timeout.NewManager()
	suite := startServer(t, svc,
		grpc.ChainUnaryInterceptor(timeout.UnaryServerInterceptorWithManager(mgr, time.Minute)),
	)

	const callers = 4
	var wg sync.WaitGroup
	errs := make([]error, callers)
	resps := make([]*testpb.PingResponse, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resps[idx], errs[idx] = suite.Client.Ping(context.Background(),
				&testpb.PingRequest{Value: "once"})
		}(i)
	}

	select {
	case <-svc.started:
	case <-time.After(time.Second):
		t.Fatal("leader handler never started")
	}
	// Give every transport call time to reach the interceptor and join.
	time.Sleep(50 * time.Millisecond)
	close(svc.release)
	wg.Wait()

	assert.Equal(t, int32(1), svc.calls.Load(), "duplicate concurrent requests run the handler once")
	for i, err := range errs {
		require.NoError(t, err)
		assert.Equal(t, "once", resps[i].Value)
	}
}

// slowPingListService blocks on its stream context before sending anything,
// exposing the stream interceptor's lifecycle to the transport.
type slowPingListService struct {
	testpb.UnimplementedTestServiceServer
}

func (s *slowPingListService) PingList(_ *testpb.PingListRequest, stream testpb.TestService_PingListServer) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestStreamServerInterceptorTimesOut(t *testing.T) {
	suite := startServer(t, &slowPingListService{},
		grpc.ChainStreamInterceptor(timeout.StreamServerInterceptor(50*time.Millisecond)),
	)

	stream, err := suite.Client.PingList(context.Background(), &testpb.PingListRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.DeadlineExceeded, st.Code())
}

func TestStreamServerInterceptorPassesThroughSuccess(t *testing.T) {
	suite := startServer(t, &testpb.TestPingService{},
		grpc.ChainStreamInterceptor(timeout.StreamServerInterceptor(time.Second)),
	)

	stream, err := suite.Client.PingList(context.Background(), &testpb.PingListRequest{Value: "v"})
	require.NoError(t, err)
	received := 0
	for {
		_, err := stream.Recv()
		if err != nil {
			break
		}
		received++
	}
	assert.Equal(t, testpb.ListResponseCount, received)
}
