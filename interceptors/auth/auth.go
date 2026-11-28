// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package auth

import (
	"context"

	middleware "github.com/grpc-ecosystem/go-grpc-middleware/v2"
	"google.golang.org/grpc"
)

// AuthFunc is the pluggable function that performs authentication.
//
// The passed in `Context` will contain the gRPC metadata.MD object (for header-based authentication) and
// the peer.Peer information that can contain transport-based credentials (e.g. `credentials.AuthInfo`).
//
// The returned context will be propagated to handlers, allowing user changes to `Context`. However,
// please make sure that the `Context` returned is a child `Context` of the one passed in.
//
// If error is returned, its `grpc.Code()` will be returned to the user as well as the verbatim message.
// Please make sure you use `codes.Unauthenticated` (lacking auth) and `codes.PermissionDenied`
// (authed, but lacking perms) appropriately.
type AuthFunc func(ctx context.Context) (context.Context, error)

// ServiceAuthFuncOverride allows a given gRPC service implementation to override the global `AuthFunc`.
//
// If a service implements the AuthFuncOverride method, it takes precedence over the `AuthFunc` method,
// and will be called instead of AuthFunc for all method invocations within that service.
type ServiceAuthFuncOverride interface {
	AuthFuncOverride(ctx context.Context, fullMethodName string) (context.Context, error)
}

// authenticate generates the call's authentication state, runs the configured
// auth function and commits at most one result into it.
//
// The returned state is stopped by the interceptor once the handler finished,
// which finalizes the generation phase for any late response. A failure, a late
// result or a repeated result never replaces an earlier outcome, so at most one
// result can take effect for the call.
func authenticate(ctx context.Context, authFunc AuthFunc, override ServiceAuthFuncOverride, fullMethod string) (context.Context, *authState, error) {
	st := newAuthState(ctx)
	// Run the auth function on the attempt context: the state is visible to
	// AuthFromMD, and stopping the attempt cancels whatever the auth function
	// started from it.
	ctx = withAuthState(st.ctx, st)

	var newCtx context.Context
	var err error
	if override != nil {
		newCtx, err = override.AuthFuncOverride(ctx, fullMethod)
	} else {
		newCtx, err = authFunc(ctx)
	}
	if err != nil {
		st.reject(err)
		return nil, st, err
	}
	if err := st.commit(newCtx); err != nil {
		return nil, st, err
	}
	handlerCtx := st.handlerContext()
	return handlerCtx, st, nil
}

// UnaryServerInterceptor returns a new unary server interceptors that performs per-request auth.
// NOTE(bwplotka): For more complex auth interceptor see https://github.com/grpc/grpc-go/blob/master/authz/grpc_authz_server_interceptors.go.
func UnaryServerInterceptor(authFunc AuthFunc) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		var override ServiceAuthFuncOverride
		if overrideSrv, ok := info.Server.(ServiceAuthFuncOverride); ok {
			override = overrideSrv
		}
		newCtx, st, err := authenticate(ctx, authFunc, override, info.FullMethod)
		if err != nil {
			st.stop()
			return nil, err
		}
		// The stop phase runs once the call is over, so no late authentication
		// result can commit after the handler observed the committed one.
		defer st.stop()
		return handler(newCtx, req)
	}
}

// StreamServerInterceptor returns a new stream server interceptors that performs per-request auth.
// NOTE(bwplotka): For more complex auth interceptor see https://github.com/grpc/grpc-go/blob/master/authz/grpc_authz_server_interceptors.go.
func StreamServerInterceptor(authFunc AuthFunc) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		var override ServiceAuthFuncOverride
		if overrideSrv, ok := srv.(ServiceAuthFuncOverride); ok {
			override = overrideSrv
		}
		newCtx, st, err := authenticate(stream.Context(), authFunc, override, info.FullMethod)
		if err != nil {
			st.stop()
			return err
		}
		// The stop phase runs once the stream handler returns; the wrapped stream
		// and its context stay valid until then.
		defer st.stop()
		wrapped := middleware.WrapServerStream(stream)
		wrapped.WrappedContext = newCtx
		return handler(srv, wrapped)
	}
}
