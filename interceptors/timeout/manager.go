// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnaryKeyFunc derives a deduplication key for a unary request. Calls sharing a
// key while one is in flight join the same coordinator and receive the same
// result. Returning ok=false opts the request out of deduplication.
type UnaryKeyFunc func(ctx context.Context, info *grpc.UnaryServerInfo, req any) (key string, ok bool)

// Manager coordinates the lifecycle of server-side timeout interceptors across
// requests: it deduplicates concurrent duplicate requests, optionally reuses
// recent results, and gates entry points while shutting down.
//
// A Manager is safe for concurrent use. The zero value is not usable; create
// one with NewManager.
type Manager struct {
	ctx     context.Context
	cancel  context.CancelFunc
	settled chan struct{}
	active  atomic.Int64

	mu       sync.Mutex
	closed   bool
	inflight map[string]*managedCall
	cache    map[string]cacheEntry
	keyFunc  UnaryKeyFunc
	cacheTTL time.Duration
}

type managedCall struct {
	ready chan struct{}

	mu     sync.Mutex
	result *outcome
}

type cacheEntry struct {
	result    *outcome
	expiresAt time.Time
}

// NewManager creates a lifecycle Manager for the server timeout interceptors.
func NewManager(opts ...ManagerOption) *Manager {
	o := evaluateManagerOptions(opts)
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		ctx:      ctx,
		cancel:   cancel,
		settled:  make(chan struct{}),
		inflight: make(map[string]*managedCall),
		cache:    make(map[string]cacheEntry),
		keyFunc:  o.keyFunc,
		cacheTTL: o.cacheTTL,
	}
}

// runUnary executes a unary handler through the manager. The leader for a key
// runs the handler once; duplicate concurrent requests wait for and reuse the
// leader's committed result. Stale callbacks cannot overwrite it because the
// coordinator only commits once.
func (m *Manager) runUnary(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
	timeout time.Duration,
) (any, error) {
	key, dedup := m.keyFunc(ctx, info, req)

	call, cached, leader, err := m.begin(key, dedup)
	if err != nil {
		return nil, err
	}
	if cached != nil {
		return cached.resp, cached.err
	}
	if !leader {
		return m.wait(call)
	}

	// Leader: own the full lifecycle and publish the single committed result.
	defer m.release()
	c := newCoordinator(timeout)
	derived, stopDerive := m.derive(ctx)
	defer stopDerive()
	callCtx, stopTimer := c.start(derived)
	defer stopTimer()

	resp, handlerErr := handler(callCtx, req)
	o, _ := c.commitHandler(resp, handlerErr)
	m.finish(key, dedup, call, o)
	return resultOf(o)
}

// runStream gates a streaming handler on the manager lifecycle. Streams are not
// deduplicated because a ServerStream cannot be shared between two handlers.
func (m *Manager) runStream(
	srv any,
	ss grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
	timeout time.Duration,
) error {
	if err := m.enter(); err != nil {
		return err
	}
	defer m.release()

	c := newCoordinator(timeout)
	derived, stopDerive := m.derive(ss.Context())
	defer stopDerive()
	ctx, cancel := c.start(derived)
	defer cancel()

	err := handler(srv, &timeoutServerStream{ServerStream: ss, ctx: ctx})
	o, _ := c.commitHandler(nil, err)
	_, err = resultOf(o)
	return err
}

// begin reserves a slot for a unary call and decides its role:
//   - cached result from a recent identical request,
//   - joiner of an in-flight identical request,
//   - leader that executes the handler,
//   - rejection once the entry point is closed.
func (m *Manager) begin(key string, dedup bool) (*managedCall, *outcome, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, nil, false, errManagerClosed
	}
	m.active.Add(1)
	if !dedup {
		// Private slot: tracked for shutdown but never shared or cached.
		return &managedCall{ready: make(chan struct{})}, nil, true, nil
	}
	if entry, ok := m.cache[key]; ok && time.Now().Before(entry.expiresAt) {
		m.active.Add(-1)
		return nil, entry.result, false, nil
	}
	if call, ok := m.inflight[key]; ok {
		return call, nil, false, nil
	}
	// Reserve the slot before releasing the lock so concurrent joiners block
	// on the leader instead of each becoming a leader themselves.
	call := &managedCall{ready: make(chan struct{})}
	m.inflight[key] = call
	return call, nil, true, nil
}

func (m *Manager) enter() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errManagerClosed
	}
	m.active.Add(1)
	return nil
}

// release marks one tracked call as settled and, if it was the last one after
// shutdown, wakes any Shutdown waiter.
func (m *Manager) release() {
	m.mu.Lock()
	remaining := m.active.Add(-1)
	settled := m.closed && remaining == 0
	var settledCh chan struct{}
	if settled {
		settledCh = m.settled
	}
	m.mu.Unlock()
	if settled {
		close(settledCh)
	}
}

// wait blocks on an in-flight identical request and returns its committed
// result. The joiner counts as a tracked call for shutdown.
func (m *Manager) wait(call *managedCall) (any, error) {
	defer m.release()
	<-call.ready
	call.mu.Lock()
	defer call.mu.Unlock()
	return resultOf(call.result)
}

// finish publishes the leader's committed outcome exactly once, caches it when
// a TTL is configured and releases the in-flight slot. Joiners blocked in wait
// are released by closing ready.
func (m *Manager) finish(key string, dedup bool, call *managedCall, o *outcome) {
	m.mu.Lock()
	if dedup {
		delete(m.inflight, key)
		if m.cacheTTL > 0 && o != nil && o.err == nil {
			m.cache[key] = cacheEntry{result: o, expiresAt: time.Now().Add(m.cacheTTL)}
		}
	}
	m.mu.Unlock()

	call.mu.Lock()
	call.result = o
	call.mu.Unlock()
	close(call.ready)
}

// derive links a call context to the manager so Shutdown signals in-flight
// calls in addition to the transport and the interceptor timeout. The returned
// cancel must be called when the call ends to release the watcher goroutine.
func (m *Manager) derive(ctx context.Context) (context.Context, context.CancelFunc) {
	derived, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-m.ctx.Done():
			cancel()
		case <-derived.Done():
		}
	}()
	return derived, cancel
}

// Shutdown closes the entry point, signals every in-flight call and waits for
// it to settle or for ctx to expire. It is idempotent: repeated calls return
// the same result without touching already settled state.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		m.cancel()
		// No tracked call will ever run release again; settle immediately.
		if m.active.Load() == 0 {
			close(m.settled)
		}
	}
	m.mu.Unlock()

	// release closes settled when the last tracked call finishes, so no
	// goroutine is leaked even if ctx expires first.
	select {
	case <-m.settled:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close shuts the manager down and waits for every in-flight call. It implements
// io.Closer and is safe to call repeatedly, including from cleanup hooks.
func (m *Manager) Close() error {
	return m.Shutdown(context.Background())
}

// PurgeCache drops cached results. It is safe to call repeatedly and
// concurrently with running requests.
func (m *Manager) PurgeCache() {
	m.mu.Lock()
	clear(m.cache)
	m.mu.Unlock()
}

// InFlight returns the number of calls currently tracked by the manager,
// including leaders and waiting duplicate requests.
func (m *Manager) InFlight() int64 {
	return m.active.Load()
}

// errManagerClosed is returned by interceptors once the entry point is closed.
var errManagerClosed = status.Error(codes.Unavailable, "grpc_timeout: server is shutting down")
