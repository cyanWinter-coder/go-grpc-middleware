// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package prometheus

import (
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
)

// rpc transaction lifecycle.
//
// One request -> metrics labels -> report is a single operation with one commit
// point. Callbacks that belong to the RPC (message counters and message
// histograms) are staged as pending work, and PostCall settles the RPC: it
// publishes the pending work together with the terminal handled counter,
// atomically per series, and only then makes the result readable by callers.
// A repeated or late callback, and a report made under a label schema that no
// longer matches the collection, are rolled back without touching the last
// complete state.
const (
	// rpcActive is the only phase in which pending work and new callbacks are
	// accepted.
	rpcActive uint8 = iota
	// rpcCommitted is terminal: PostCall published the one result.
	rpcCommitted
	// rpcAborted is terminal: a schema mismatch or shutdown rolled the
	// uncommitted work back.
	rpcAborted
)

// maxPendingOperations bounds the staged work of one RPC. Long-lived streams can
// produce an unbounded number of message callbacks; past this cap callbacks are
// applied immediately so memory stays bounded while their counts are preserved.
// Normal RPCs stay well below the cap and therefore commit fully atomically.
const maxPendingOperations = 1 << 13

var (
	// ErrRPCSettled is returned by PostCall on an RPC that already has a
	// committed or rolled-back result. A repeated request (and any retry of it)
	// must read that result instead of counting the RPC again.
	ErrRPCSettled = errors.New("prometheus: rpc already settled")
	// ErrStaleLabelSchema is returned by PostCall when the report was prepared
	// under a label schema that differs from the collection's current schema.
	// The report is rolled back rather than counted against labels it was not
	// built for.
	ErrStaleLabelSchema = errors.New("prometheus: report prepared under a superseded label schema")
)

// rpcResult is the immutable outcome of a settled RPC. It is stored once and
// returned to every later caller, so a late retry observes the original result.
type rpcResult struct {
	// Code is the gRPC status code recorded at the commit point.
	Code codes.Code
	// Duration is the RPC duration recorded at the commit point.
	Duration time.Duration
	// Err is nil for the single winning commit; it names why a later PostCall
	// was refused (ErrRPCSettled or ErrStaleLabelSchema).
	Err error
}

// operation is one staged callback. Exactly one of the function fields is set
// and is invoked once if the RPC commits.
type operation struct {
	counter func()
	observe func()
}

func (o operation) run() {
	if o.counter != nil {
		o.counter()
	}
	if o.observe != nil {
		o.observe()
	}
}

// rpcTxn owns the single result of one request -> labels -> report operation.
//
// Its transitions are:
//
//   - stage: active -> active, for message counters and histograms. Staged work
//     is invisible until commit; past the cap it is applied immediately so
//     long streams stay bounded.
//   - commit: active -> committed, at most once. The pending operations are
//     published under the transaction lock, then the result is stored for
//     replay.
//   - abort: active -> aborted. All pending work is discarded. A report made
//     under a superseded label schema rolls back this way.
//   - stop: active -> aborted. Shutdown discards pending work exactly once.
//
// The transaction is safe for concurrent use.
type rpcTxn struct {
	mu      sync.Mutex
	phase   uint8
	pending []operation
	result  rpcResult
}

func newRPCTxn() *rpcTxn {
	return &rpcTxn{}
}

// stage records work to publish on commit. It reports false once the
// transaction is terminal; the caller then simply does nothing, which is how a
// late message callback is prevented from counting twice.
//
// Past maxPendingOperations the operation is applied immediately: the count is
// preserved and memory stays bounded, at the cost of making the overflowed work
// visible before the commit point. This is only reachable on very long streams.
func (t *rpcTxn) stage(op operation) bool {
	t.mu.Lock()
	if t.phase != rpcActive {
		t.mu.Unlock()
		return false
	}
	if len(t.pending) >= maxPendingOperations {
		t.mu.Unlock()
		op.run()
		return true
	}
	t.pending = append(t.pending, op)
	t.mu.Unlock()
	return true
}

// admit runs op immediately while the transaction is active, as the RPC's
// admission commit point. It reports false when the transaction is terminal,
// e.g. when Stop rolled it back between provisioning and admission, so an
// admission never mutates metrics for an RPC the collection already cut off.
func (t *rpcTxn) admit(op operation) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.phase != rpcActive {
		return false
	}
	op.run()
	return true
}

// commit publishes the RPC result exactly once. The staged operations run while
// the transaction lock is held, so they become visible as one unit and no
// concurrent commit can interleave.
//
// commit returns the stored result and the outcome of this call. It returns a
// nil error only for the single winning transition. Every later call returns
// ErrRPCSettled together with the original stored result, so a duplicate
// PostCall or a retry gets the original outcome instead of a second report.
// The publish callback runs before staged work is released and may reject the
// commit (e.g. on a stale label schema); in that case the uncommitted work is
// rolled back and the rollback error is both returned and stored for replay.
func (t *rpcTxn) commit(duration time.Duration, code codes.Code, publish func() error) (rpcResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	switch t.phase {
	case rpcActive:
	case rpcCommitted, rpcAborted:
		return t.result, ErrRPCSettled
	}

	if publish != nil {
		if err := publish(); err != nil {
			t.rollbackLocked(rpcResult{Code: code, Duration: duration, Err: err})
			return t.result, err
		}
	}
	for _, op := range t.pending {
		op.run()
	}
	t.pending = nil
	t.phase = rpcCommitted
	t.result = rpcResult{Code: code, Duration: duration}
	return t.result, nil
}

// abort rolls the uncommitted transaction back. A committed result is never
// touched, so the last complete state survives a later failure.
func (t *rpcTxn) abort() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.phase != rpcActive {
		return false
	}
	t.rollbackLocked(rpcResult{Err: ErrRPCSettled})
	return true
}

// rollbackLocked discards pending work and records the rollback result.
func (t *rpcTxn) rollbackLocked(result rpcResult) {
	t.pending = nil
	t.phase = rpcAborted
	if result.Err == nil {
		result.Err = ErrRPCSettled
	}
	t.result = result
}

// lifecycle tracks in-flight transactions of one metrics collection so that
// Stop can refuse new work and deterministically release what is already
// allocated.
//
// Once stopped, acquire returns nil and the caller performs no metric work.
// Stopping also aborts every in-flight transaction and drops the tracking map,
// so no pending operation survives shutdown.
type lifecycle struct {
	mu     sync.Mutex
	closed bool
	active map[*rpcTxn]struct{}
}

func newLifecycle() *lifecycle {
	return &lifecycle{active: make(map[*rpcTxn]struct{})}
}

// acquire creates and tracks a new transaction. It returns nil when the
// collection is stopped: new work is cut off at the boundary.
func (l *lifecycle) acquire() *rpcTxn {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	txn := newRPCTxn()
	l.active[txn] = struct{}{}
	return txn
}

// release stops tracking txn once it settled. It is idempotent and safe to call
// for a nil transaction.
func (l *lifecycle) release(txn *rpcTxn) {
	if txn == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.active, txn)
}

// stop cuts off new work and aborts every transaction that has not committed.
// It returns the number of transactions it rolled back. The tracking map is
// dropped so the memory it held is deterministically released.
func (l *lifecycle) stop() int {
	l.mu.Lock()
	active := l.active
	l.active = make(map[*rpcTxn]struct{})
	l.closed = true
	l.mu.Unlock()

	aborted := 0
	for txn := range active {
		if txn.abort() {
			aborted++
		}
	}
	return aborted
}
