// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

// Copyright 2017 David Ackroyd. All Rights Reserved.
// See LICENSE for licensing terms.

package recovery

import "context"

var defaultOptions = &options{
	recoveryHandlerFunc: nil,
}

type options struct {
	recoveryHandlerFunc RecoveryHandlerFuncContext
	// panicPolicy, when set, enables single-commit stream guarding. When nil the interceptor
	// keeps its original, allocation-free fast path.
	panicPolicy   PanicPolicy
	panicObserver PanicObserver
}

func evaluateOptions(opts []Option) *options {
	optCopy := &options{}
	*optCopy = *defaultOptions
	for _, o := range opts {
		o(optCopy)
	}
	return optCopy
}

type Option func(*options)

// WithRecoveryHandler customizes the function for recovering from a panic.
func WithRecoveryHandler(f RecoveryHandlerFunc) Option {
	return func(o *options) {
		o.recoveryHandlerFunc = RecoveryHandlerFuncContext(func(ctx context.Context, p any) error {
			return f(p)
		})
	}
}

// WithRecoveryHandlerContext customizes the function for recovering from a panic.
func WithRecoveryHandlerContext(f RecoveryHandlerFuncContext) Option {
	return func(o *options) {
		o.recoveryHandlerFunc = f
	}
}

// WithPanicPolicy enables single-commit panic handling with an explicit policy.
//
// When configured, stream RPCs are wrapped so that the interceptor and the policy share a
// commit token: the recovery error is the one and only terminal result, and after a panic all
// late stream writes are rejected. Stream-level panics roll the stream's pending metadata back
// to its last known-good snapshot before the policy runs.
//
// Without this option the interceptor retains its original behaviour and allocates no extra
// state on the normal path.
func WithPanicPolicy(policy PanicPolicy) Option {
	return func(o *options) {
		o.panicPolicy = policy
	}
}

// WithPanicObserver registers a structured observer for recovered panics. It is invoked at most
// once per panicked RPC, after the policy has settled the call, and never on the normal path.
func WithPanicObserver(observer PanicObserver) Option {
	return func(o *options) {
		o.panicObserver = observer
	}
}

// effectivePolicy builds the policy used at runtime. A configured PanicObserver is layered on
// top so that observers fire exactly once per panicked RPC regardless of the chosen policy.
func (o *options) effectivePolicy() PanicPolicy {
	var policy PanicPolicy
	if o.panicPolicy != nil {
		policy = o.panicPolicy
	} else {
		policy = &defaultPanicPolicy{
			recoveryHandler: o.recoveryHandlerFunc,
			captureStack:    true,
		}
	}
	if o.panicObserver != nil {
		inner := policy
		observer := o.panicObserver
		policy = PanicPolicyFunc(func(ctx context.Context, event PanicEvent) error {
			err := inner.Recover(ctx, event)
			observer(event)
			return err
		})
	}
	return policy
}

// guarded reports whether single-commit stream guarding is enabled.
func (o *options) guarded() bool {
	return o.panicPolicy != nil || o.panicObserver != nil
}
