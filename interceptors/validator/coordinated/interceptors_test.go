// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/validator/coordinated"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/testing/testpb"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// CoordinatedValidatorSuite mirrors ValidatorTestSuite but drives traffic
// through the coordinator-backed interceptor, proving the wire-level contract
// (InvalidArgument on bad messages, untouched success results) is preserved.
type CoordinatedValidatorSuite struct {
	*testpb.InterceptorTestSuite
	coordinator *coordinated.Coordinator
	commits     []coordinated.Commit
}

func (s *CoordinatedValidatorSuite) TestValidPasses_Unary() {
	_, err := s.Client.Ping(s.SimpleCtx(), testpb.GoodPing)
	s.Assert().NoError(err)
}

func (s *CoordinatedValidatorSuite) TestInvalidErrors_Unary() {
	_, err := s.Client.Ping(s.SimpleCtx(), testpb.BadPing)
	s.Require().Error(err)
	// Across the gRPC boundary only the status survives; the client still
	// sees InvalidArgument exactly like the classic validator interceptor.
	s.Assert().Equal(codes.InvalidArgument, status.Code(err))

	// Server-side, the retained history records the validation failure and
	// the coordinator exposes one validation-failed request.
	stats := s.coordinator.Stats()
	s.Assert().Equal(1, stats.ValidationFail)
}

func (s *CoordinatedValidatorSuite) TestCommitOrderObserved() {
	ctx := metadata.AppendToOutgoingContext(s.SimpleCtx(), "x-request-id", "order-1")
	_, err := s.Client.Ping(ctx, testpb.GoodPing)
	s.Require().NoError(err)

	history, ok := s.coordinator.History("order-1")
	s.Require().True(ok)
	got := make([]coordinated.State, 0, len(history))
	for _, c := range history {
		got = append(got, c.State)
	}
	s.Assert().Equal(
		[]coordinated.State{
			coordinated.StateReceived,
			coordinated.StateValidating,
			coordinated.StateInvoking,
			coordinated.StateSucceeded,
		}, got)
	for i := 1; i < len(history); i++ {
		s.Assert().Greater(history[i].Seq, history[i-1].Seq)
	}
}

func (s *CoordinatedValidatorSuite) TestStreamValidation() {
	stream, err := s.Client.PingList(s.SimpleCtx(), testpb.BadPingList)
	s.Require().NoError(err)
	_, err = stream.Recv()
	s.Require().Error(err)
	s.Assert().Equal(codes.InvalidArgument, status.Code(err))
}

func (s *CoordinatedValidatorSuite) TestValidStream() {
	stream, err := s.Client.PingList(s.SimpleCtx(), testpb.GoodPingList)
	s.Require().NoError(err)
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		s.Assert().NoError(err)
	}
}

func TestCoordinatedInterceptorSuite(t *testing.T) {
	s := &CoordinatedValidatorSuite{}
	coord := coordinated.New(
		coordinated.WithCommitObserver(func(cm coordinated.Commit) {
			s.commits = append(s.commits, cm)
		}),
	)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	s.coordinator = coord

	s.InterceptorTestSuite = &testpb.InterceptorTestSuite{
		ServerOpts: []grpc.ServerOption{
			grpc.UnaryInterceptor(coord.UnaryServerInterceptor()),
			grpc.StreamInterceptor(coord.StreamServerInterceptor()),
		},
	}
	suite.Run(t, s)
}

// TestCoordinatedInterceptorFailFastAndCallback checks option parity with
// validator.WithFailFast and validator.WithOnValidationErrCallback.
func TestCoordinatedInterceptorFailFastAndCallback(t *testing.T) {
	var rawErrs []error
	coord := coordinated.New()
	t.Cleanup(func() { require.NoError(t, coord.Close()) })

	s := &testpb.InterceptorTestSuite{
		ServerOpts: []grpc.ServerOption{
			grpc.UnaryInterceptor(coord.UnaryServerInterceptor(
				coordinated.WithFailFast(),
				coordinated.WithOnValidationErrCallback(func(_ context.Context, err error) {
					rawErrs = append(rawErrs, err)
				}),
			)),
		},
	}
	suite.Run(t, &failFastSuite{InterceptorTestSuite: s, rawErrs: &rawErrs})
}

type failFastSuite struct {
	*testpb.InterceptorTestSuite
	rawErrs *[]error
}

func (s *failFastSuite) TestBadPing() {
	_, err := s.Client.Ping(s.SimpleCtx(), testpb.BadPing)
	s.Require().Error(err)
	s.Assert().Equal(codes.InvalidArgument, status.Code(err))
	s.Assert().Len(*s.rawErrs, 1)
}
