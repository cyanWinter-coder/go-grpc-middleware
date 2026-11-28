// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// requestIDMDKey is the default metadata key carrying a request identifier.
const requestIDMDKey = "x-request-id"

// RequestIDFunc extracts a stable identifier for a request. Returning an empty
// string makes the interceptor fall back to a generated per-call ID, which
// effectively disables cross-call deduplication while retaining tracking.
type RequestIDFunc func(ctx context.Context, method string, req any) string

// InterceptorOptions configures the gRPC interceptors.
type InterceptorOptions struct {
	// RequestID extracts the dedup key. Defaults to the x-request-id metadata
	// value, falling back to a unique ID per call.
	RequestID RequestIDFunc
	// Validate, when set, overrides the default message validator. The default
	// invokes the same Validate/ValidateAll convention as the validator
	// package, so existing generated messages work unchanged.
	Validate ValidateFunc
	// FailFast mirrors validator.WithFailFast for the default validator.
	FailFast bool
	// OnValidationErr mirrors validator.WithOnValidationErrCallback and is
	// invoked with the raw validation error before it is wrapped.
	OnValidationErr func(ctx context.Context, err error)
}

// InterceptorOption customizes the gRPC interceptors.
type InterceptorOption func(*InterceptorOptions)

// WithRequestIDFunc sets the request ID extraction function.
func WithRequestIDFunc(fn RequestIDFunc) InterceptorOption {
	return func(o *InterceptorOptions) { o.RequestID = fn }
}

// WithFailFast makes the default validator stop at the first error.
func WithFailFast() InterceptorOption {
	return func(o *InterceptorOptions) { o.FailFast = true }
}

// WithOnValidationErrCallback registers a hook invoked with the raw
// validation error, matching validator.WithOnValidationErrCallback.
func WithOnValidationErrCallback(fn func(ctx context.Context, err error)) InterceptorOption {
	return func(o *InterceptorOptions) { o.OnValidationErr = fn }
}

// WithValidateFunc replaces the default message validation function.
func WithValidateFunc(fn ValidateFunc) InterceptorOption {
	return func(o *InterceptorOptions) { o.Validate = fn }
}

func evaluateInterceptorOpts(opts []InterceptorOption) *InterceptorOptions {
	o := &InterceptorOptions{RequestID: defaultRequestID}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

func defaultRequestID(ctx context.Context, _ string, _ any) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(requestIDMDKey); len(vals) > 0 && vals[0] != "" {
			return vals[0]
		}
	}
	return newRequestID()
}

// UnaryServerInterceptor returns a unary server interceptor that drives
// receive -> validate -> invoke through the coordinator.
//
// On the wire the behavior is compatible with validator.UnaryServerInterceptor:
// invalid messages are rejected with InvalidArgument and successful calls
// return the handler's result untouched. The difference is observability and
// retry safety: every stage is committed in order, validation failures retain
// the request history, duplicate calls are deduplicated, and the returned
// error remains an InvalidArgument gRPC status (wrapped in *ValidationError).
func (c *Coordinator) UnaryServerInterceptor(opts ...InterceptorOption) grpc.UnaryServerInterceptor {
	o := evaluateInterceptorOpts(opts)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		id := o.RequestID(ctx, info.FullMethod, req)
		validate := o.Validate
		if validate == nil {
			validate = defaultValidate(o)
		}
		return c.Execute(ctx, id, req, validate, func(ctx context.Context, req any) (any, error) {
			return handler(ctx, req)
		})
	}
}

// RetryUnary re-enters the pipeline for a request previously failed with a
// transient (non-validation) error. It is intended for server-side retry
// loops; the interceptor itself never retries automatically.
func (c *Coordinator) RetryUnary(ctx context.Context, id string, req any, handler grpc.UnaryHandler, opts ...InterceptorOption) (any, error) {
	o := evaluateInterceptorOpts(opts)
	validate := o.Validate
	if validate == nil {
		validate = defaultValidate(o)
	}
	return c.Retry(ctx, id, req, validate, func(ctx context.Context, req any) (any, error) {
		return handler(ctx, req)
	})
}

// StreamServerInterceptor returns a stream server interceptor that validates
// inbound messages through the coordinator. Each inbound message gets its own
// coordinator entry keyed by stream ID and message index; a failing message
// produces InvalidArgument without corrupting state established by earlier
// messages.
func (c *Coordinator) StreamServerInterceptor(opts ...InterceptorOption) grpc.StreamServerInterceptor {
	o := evaluateInterceptorOpts(opts)
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		id := o.RequestID(stream.Context(), info.FullMethod, nil)
		wrapper := &coordinatedStream{
			ServerStream: stream,
			coordinator:  c,
			opts:         o,
			requestID:    id,
		}
		return handler(srv, wrapper)
	}
}

type coordinatedStream struct {
	grpc.ServerStream
	coordinator *Coordinator
	opts        *InterceptorOptions
	requestID   string
	msgIndex    atomic.Uint64
}

// RecvMsg mirrors recvWrapper.RecvMsg from the validator package but routes
// validation through the coordinator, so per-message validation failures are
// committed in order and remain inspectable afterwards.
func (s *coordinatedStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	validate := s.opts.Validate
	if validate == nil {
		validate = defaultValidate(s.opts)
	}
	idx := s.msgIndex.Add(1)
	msgID := streamMessageID(s.requestID, idx)
	_, err := s.coordinator.Execute(s.Context(), msgID, m, validate,
		func(context.Context, any) (any, error) { return nil, nil })
	return err
}

func streamMessageID(streamID string, index uint64) string {
	return streamID + "/msg/" + uitoa(index)
}
