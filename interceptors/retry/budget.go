// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package retry

import (
	"context"
	"sync/atomic"
)

// retryBudgetKey is the context key under which the retry budget of the current
// logical call is propagated to nested retry interceptors.
type retryBudgetKey struct{}

// retryBudget is shared between all retry interceptors participating in the same
// logical call. The initial attempt of every layer belongs to the same logical
// attempt and does not consume a slot; only retries (attempt >= 1) draw from the
// budget, so nested retry limits are not multiplied per layer.
type retryBudget struct {
	// capacity is the number of retries the outermost layer allows in total,
	// i.e. its maximum number of attempts minus the initial one.
	capacity uint64
	// used counts the retries already started across every retry layer.
	used atomic.Uint64
}

// budgetFromCtx returns the budget shared by the logical call carried by ctx, or
// nil when the call runs outside of a retry interceptor.
func budgetFromCtx(ctx context.Context) *retryBudget {
	b, _ := ctx.Value(retryBudgetKey{}).(*retryBudget)
	return b
}

// ctxWithBudget attaches the shared budget to a derived context. The derived
// context is passed down the interceptor chain so that nested retry interceptors
// discover and reuse the budget instead of creating their own.
func ctxWithBudget(ctx context.Context, budget *retryBudget) context.Context {
	return context.WithValue(ctx, retryBudgetKey{}, budget)
}

// retryBudgetFor returns the budget shared by the logical call carried by ctx, or
// creates a new one for an outermost retry layer. A nested layer always reuses
// the enclosing budget, including its capacity, so it can never extend the
// total number of attempts beyond the outermost limit.
func retryBudgetFor(ctx context.Context, maxAttempts uint) *retryBudget {
	if budget := budgetFromCtx(ctx); budget != nil {
		return budget
	}
	capacity := uint64(0)
	if maxAttempts > 0 {
		capacity = uint64(maxAttempts - 1)
	}
	return &retryBudget{capacity: capacity}
}

// consumeRetry reserves one retry slot of the shared budget. It reports false
// once the outermost retry layer has exhausted its overall limit.
func (b *retryBudget) consumeRetry() bool {
	if b == nil || b.capacity == 0 {
		return false
	}
	for {
		current := b.used.Load()
		if current >= b.capacity {
			return false
		}
		if b.used.CompareAndSwap(current, current+1) {
			return true
		}
	}
}
