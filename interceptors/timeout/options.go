// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout

import (
	"context"
	"time"

	"google.golang.org/grpc"
)

type managerOptions struct {
	keyFunc  UnaryKeyFunc
	cacheTTL time.Duration
}

// ManagerOption customizes a Manager.
type ManagerOption func(*managerOptions)

func evaluateManagerOptions(opts []ManagerOption) *managerOptions {
	o := &managerOptions{
		keyFunc: defaultUnaryKey,
	}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// defaultUnaryKey deduplicates concurrent requests of the same gRPC method.
func defaultUnaryKey(ctx context.Context, info *grpc.UnaryServerInfo, _ any) (string, bool) {
	if info == nil {
		return "", false
	}
	return info.FullMethod, true
}

// WithUnaryKeyFunc customizes how duplicate unary requests are recognized. The
// default implementation keys on the full method name. Return ok=false to opt a
// request out of deduplication and result caching.
func WithUnaryKeyFunc(f UnaryKeyFunc) ManagerOption {
	return func(o *managerOptions) {
		if f != nil {
			o.keyFunc = f
		}
	}
}

// WithResultCacheTTL makes successful results reusable for repeated requests
// for ttl after they are committed. A zero ttl (the default) disables caching;
// concurrent duplicate requests are still coalesced while in flight.
func WithResultCacheTTL(ttl time.Duration) ManagerOption {
	return func(o *managerOptions) {
		if ttl > 0 {
			o.cacheTTL = ttl
		}
	}
}
