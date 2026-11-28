// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

// Copyright 2017 David Ackroyd. All Rights Reserved.
// See LICENSE for licensing terms.

package recovery

import (
	"context"
	"fmt"
	"runtime"

	"google.golang.org/grpc"
)

// RecoveryHandlerFunc is a function that recovers from the panic `p` by returning an `error`.
type RecoveryHandlerFunc func(p any) (err error)

// RecoveryHandlerFuncContext is a function that recovers from the panic `p` by returning an `error`.
// The context can be used to extract request scoped metadata and context values.
type RecoveryHandlerFuncContext func(ctx context.Context, p any) (err error)

// UnaryServerInterceptor returns a new unary server interceptor for panic recovery.
func UnaryServerInterceptor(opts ...Option) grpc.UnaryServerInterceptor {
	o := evaluateOptions(opts)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (_ any, err error) {
		if !o.guarded() {
			// Original fast path: no extra state on the normal path.
			defer func() {
				if r := recover(); r != nil {
					err = recoverFrom(ctx, r, o.recoveryHandlerFunc)
				}
			}()
			return handler(ctx, req)
		}

		token := newCommitToken()
		policy := o.effectivePolicy()
		defer func() {
			r := recover()
			if r == nil {
				return
			}
			// Claim the single settlement before running the policy. A nested guarded
			// component that already settled the RPC loses the claim and just returns the
			// committed result, so the policy and observer run exactly once.
			if !token.claimSettlement() {
				if existing := token.settledError(); existing != nil {
					err = existing
				}
				return
			}
			settled := policy.Recover(ctx, PanicEvent{
				Phase:      PhaseHandler,
				Panic:      r,
				Stack:      captureStack(),
				FullMethod: info.FullMethod,
			})
			token.resolve(settled)
			err = settled
		}()

		resp, err := handler(ctx, req)
		if err == nil {
			// Normal completion publishes the result only while the token is active.
			token.tryCommit()
		}
		return resp, err
	}
}

// StreamServerInterceptor returns a new streaming server interceptor for panic recovery.
func StreamServerInterceptor(opts ...Option) grpc.StreamServerInterceptor {
	o := evaluateOptions(opts)
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		if !o.guarded() {
			// Original fast path: no extra state on the normal path.
			defer func() {
				if r := recover(); r != nil {
					err = recoverFrom(stream.Context(), r, o.recoveryHandlerFunc)
				}
			}()
			return handler(srv, stream)
		}

		token := newCommitToken()
		policy := o.effectivePolicy()
		guarded := newGuardedServerStream(stream, token, policy, info.FullMethod)
		defer func() {
			r := recover()
			if r == nil {
				return
			}
			// A stream-level panic already rolled back the snapshot and settled the RPC inside
			// the guard. Return its committed error rather than settling a second time.
			if sp, ok := r.(streamPanic); ok {
				err = sp.committedError()
				return
			}
			// The handler panicked directly: settleHandler funnels through the same single-commit
			// path, so an already settled token makes this a no-op.
			err = guarded.settleHandler(r)
		}()

		err = handler(srv, guarded)
		if err == nil {
			// Normal completion: commit only while active. An invalidated token means a panic
			// already produced the terminal result, so a late nil return cannot overwrite it.
			token.tryCommit()
		}
		return err
	}
}

func recoverFrom(ctx context.Context, p any, r RecoveryHandlerFuncContext) error {
	if r != nil {
		return r(ctx, p)
	}
	stack := make([]byte, 64<<10)
	stack = stack[:runtime.Stack(stack, false)]
	return &PanicError{Panic: p, Stack: stack}
}

type PanicError struct {
	Panic any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("panic caught: %v\n\n%s", e.Panic, e.Stack)
}
