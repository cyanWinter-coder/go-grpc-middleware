// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package recovery

import (
	"sync"
	"sync/atomic"
)

// commitState is the lifecycle state of a single RPC's commit token.
type commitState int32

const (
	// commitActive means the RPC is in flight and the result may still be written exactly once.
	commitActive commitState = iota
	// commitCommitted means the RPC finished and its terminal result has been published.
	commitCommitted
	// commitInvalid means a panic invalidated the token; the terminal result will be (or has
	// been) published through the recovery path, and no other writer may touch the stream.
	commitInvalid
)

// commitToken enforces single-commit semantics for one RPC invocation.
//
// The recovery interceptor and the PanicPolicy share the same token. Exactly one terminal
// result can be committed: either the handler's normal return or the recovery error produced
// after a panic. Once the token leaves the active state, every late write attempt is rejected,
// so a goroutine that outlives the handler cannot publish a second result onto the same stream.
type commitToken struct {
	mu    sync.Mutex
	state atomic.Int32

	settleOnce sync.Once
	settledErr error
}

func newCommitToken() *commitToken {
	t := &commitToken{}
	t.state.Store(int32(commitActive))
	return t
}

// State returns the current commit state.
func (t *commitToken) State() commitState {
	return commitState(t.state.Load())
}

// Active reports whether the token still accepts writes.
func (t *commitToken) Active() bool {
	return t.State() == commitActive
}

// tryCommit transitions active -> committed and reports whether the transition happened.
// A false result means another path (recovery) already settled the RPC.
func (t *commitToken) tryCommit() bool {
	return t.state.CompareAndSwap(int32(commitActive), int32(commitCommitted))
}

// invalidate transitions active -> invalid, recording the terminal error exactly once. It is a
// no-op once the token has settled, which makes the close/recovery path safe to run repeatedly.
// It reports whether the caller was the path that invalidated the token.
func (t *commitToken) invalidate(err error) bool {
	swapped := t.state.CompareAndSwap(int32(commitActive), int32(commitInvalid))
	if swapped {
		t.settleOnce.Do(func() { t.settledErr = err })
	}
	return swapped
}

// claimSettlement reserves the right to settle the RPC exactly once. The first caller wins and
// must follow up with resolve; every later caller loses and reads the committed result instead
// of running the panic policy a second time.
func (t *commitToken) claimSettlement() bool {
	return t.state.CompareAndSwap(int32(commitActive), int32(commitInvalid))
}

// resolve records the terminal error of a previously claimed settlement.
func (t *commitToken) resolve(err error) {
	t.settleOnce.Do(func() { t.settledErr = err })
}

// settledError returns the error recorded by the path that invalidated the token, or nil.
func (t *commitToken) settledError() error {
	return t.settledErr
}

// lock holds the token's mutex for the duration of a guarded stream operation so that a panic
// recovery cannot commit while a write is in progress (and vice versa).
func (t *commitToken) lock()   { t.mu.Lock() }
func (t *commitToken) unlock() { t.mu.Unlock() }
