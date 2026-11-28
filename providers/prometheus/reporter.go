// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package prometheus

import (
	"context"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors"
	"github.com/prometheus/client_golang/prometheus"
)

// reporter is the per-RPC view of one metrics collection.
//
// It binds once, at provisioning time, to the collection's current label schema
// bundle. Both the "started" admission counter and the vectors used at the
// commit point come from that exact bundle, so the reporter never caches a label
// answer that differs from the metrics it writes to.
//
// Callbacks that belong to the RPC after admission (message counters) are staged
// into one transaction. PostCall is the commit point: it publishes the staged
// message counters together with the terminal handled counter and handling
// histogram as a unit, then settles the transaction and stores the outcome for
// replay. External readers therefore only ever observe completed results.
type reporter struct {
	collection collection
	// bundle is the schema version this reporter was provisioned against and
	// writes to.
	bundle *metricBundle
	// txn is the transaction message callbacks stage into and PostCall commits.
	// It is nil after the collection was stopped or after the RPC settled.
	txn *rpcTxn

	typ             interceptors.GRPCType
	service, method string
	kind            Kind
	exemplar        prometheus.Labels
	contextLabels   []string
}

// PostCall is the RPC's commit point. It publishes the staged message counters
// and the terminal handled counter/histogram as one unit and stores the outcome.
//
// A duplicate PostCall, a late callback, or a retry of the same RPC returns the
// original result and never counts the RPC again. A report whose label schema
// was superseded while the RPC was in flight is rolled back, leaving the last
// complete state untouched.
func (r *reporter) PostCall(err error, rpcDuration time.Duration) {
	// get status code from error
	status := FromError(err)
	code := status.Code()

	if r.txn == nil {
		// The collection was stopped before this RPC started; no metric work is
		// accepted and no new resource is allocated.
		return
	}

	publish := func() error {
		// Re-resolve the current bundle under the collection's read lock so the
		// schema check and the increment observe the same version. A concurrent
		// SetLabelSchema waits for this commit to finish.
		return r.collection.withCurrentBundle(func(current *metricBundle) error {
			if current != r.bundle {
				return ErrStaleLabelSchema
			}
			r.incrementWithExemplar(current.handled, joinLabelValues(
				[]string{string(r.typ), r.service, r.method, code.String()}, r.contextLabels,
			)...)
			if current.handledHistogram != nil {
				r.observeWithExemplar(current.handledHistogram, rpcDuration.Seconds(), joinLabelValues(
					[]string{string(r.typ), r.service, r.method}, r.contextLabels,
				)...)
			}
			return nil
		})
	}
	_, _ = r.txn.commit(rpcDuration, code, publish)
	r.release()
}

// PostMsgSend stages the sent-message counter (and, for clients, the send
// histogram). A late callback after the commit point stages nothing and is
// therefore never counted twice.
func (r *reporter) PostMsgSend(_ any, err error, sendDuration time.Duration) {
	labels := joinLabelValues([]string{string(r.typ), r.service, r.method}, r.contextLabels)
	switch r.kind {
	case KindServer:
		if err == nil {
			r.stageCounter(r.bundle.msgSent, labels)
		}
	case KindClient:
		if err == nil {
			r.stageCounter(r.bundle.msgSent, labels)
		}
		r.stageObservation(r.bundle.sendHistogram, sendDuration, labels)
	}
}

// PostMsgReceive stages the received-message counter (and, for clients, the
// receive histogram). A late callback after the commit point stages nothing and
// is therefore never counted twice.
func (r *reporter) PostMsgReceive(_ any, err error, recvDuration time.Duration) {
	labels := joinLabelValues([]string{string(r.typ), r.service, r.method}, r.contextLabels)
	switch r.kind {
	case KindServer:
		if err == nil {
			r.stageCounter(r.bundle.msgReceived, labels)
		}
	case KindClient:
		if err == nil {
			r.stageCounter(r.bundle.msgReceived, labels)
		}
		r.stageObservation(r.bundle.recvHistogram, recvDuration, labels)
	}
}

func (r *reporter) stageCounter(c *prometheus.CounterVec, labels []string) {
	if r.txn == nil || c == nil {
		return
	}
	_ = r.txn.stage(operation{counter: func() { r.incrementWithExemplar(c, labels...) }})
}

func (r *reporter) stageObservation(h *prometheus.HistogramVec, d time.Duration, labels []string) {
	if r.txn == nil || h == nil {
		return
	}
	_ = r.txn.stage(operation{observe: func() { r.observeWithExemplar(h, d.Seconds(), labels...) }})
}

// release returns the transaction to the collection's lifecycle. It is
// idempotent and safe for reporters that never provisioned a transaction.
func (r *reporter) release() {
	if r.txn == nil {
		return
	}
	if r.collection != nil {
		r.collection.lifecycleRef().release(r.txn)
	}
	r.txn = nil
}

func (r *reporter) incrementWithExemplar(c *prometheus.CounterVec, lvals ...string) {
	c.WithLabelValues(lvals...).(prometheus.ExemplarAdder).AddWithExemplar(1, r.exemplar)
}

func (r *reporter) observeWithExemplar(h *prometheus.HistogramVec, value float64, lvals ...string) {
	h.WithLabelValues(lvals...).(prometheus.ExemplarObserver).ObserveWithExemplar(value, r.exemplar)
}

// collection is the minimal surface shared by ServerMetrics and ClientMetrics
// that reporter provisioning needs: the current schema bundle and the RPC
// lifecycle.
type collection interface {
	current() *metricBundle
	lifecycleRef() *lifecycle
	// withCurrentBundle runs fn under the collection's read lock with the
	// current bundle. A concurrent SetLabelSchema waits for fn to finish, so the
	// schema cannot change in the middle of a commit.
	withCurrentBundle(fn func(*metricBundle) error) error
}

func (m *ServerMetrics) lifecycleRef() *lifecycle { return m.lifecycle }
func (m *ClientMetrics) lifecycleRef() *lifecycle { return m.lifecycle }

func (m *ServerMetrics) withCurrentBundle(fn func(*metricBundle) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return fn(m.bundle)
}

func (m *ClientMetrics) withCurrentBundle(fn func(*metricBundle) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return fn(m.bundle)
}

var (
	_ collection = (*ServerMetrics)(nil)
	_ collection = (*ClientMetrics)(nil)
)

type reportable struct {
	clientMetrics *ClientMetrics
	serverMetrics *ServerMetrics

	opts []Option
}

func (rep *reportable) ServerReporter(ctx context.Context, meta interceptors.CallMeta) (interceptors.Reporter, context.Context) {
	return rep.reporter(ctx, rep.serverMetrics, nil, meta, KindServer)
}

func (rep *reportable) ClientReporter(ctx context.Context, meta interceptors.CallMeta) (interceptors.Reporter, context.Context) {
	return rep.reporter(ctx, nil, rep.clientMetrics, meta, KindClient)
}

func (rep *reportable) reporter(ctx context.Context, sm *ServerMetrics, cm *ClientMetrics, meta interceptors.CallMeta, kind Kind) (interceptors.Reporter, context.Context) {
	var c config
	c.apply(rep.opts)

	var coll collection
	switch kind {
	case KindServer:
		if sm != nil {
			coll = sm
		}
	case KindClient:
		if cm != nil {
			coll = cm
		}
	}
	if coll == nil {
		// A reportable without a metrics collection cannot report. Return a
		// no-op reporter rather than a half-initialised one.
		return interceptors.NoopReporter{}, ctx
	}

	// Provision the transaction first. A repeated request resolves to its
	// existing transaction; after Stop, acquire returns nil and no work at all
	// is performed for this RPC.
	txn := coll.lifecycleRef().acquire()

	r := &reporter{
		collection: coll,
		txn:        txn,
		typ:        meta.Typ,
		service:    meta.Service,
		method:     meta.Method,
		kind:       kind,
	}
	if c.exemplarFn != nil {
		r.exemplar = c.exemplarFn(ctx)
	}

	// Bind the reporter to one schema version and publish the admission counter
	// from that same version. If a migration races this admission, re-resolve
	// the schema and retry with labels that match the new vectors.
	for attempt := 0; ; attempt++ {
		bundle := coll.current()
		if c.labelsFn != nil {
			r.contextLabels = bundle.schema.contextValues(c.labelsFn(ctx))
		} else if len(bundle.schema.contextLabels) > 0 {
			r.contextLabels = bundle.schema.contextValues(nil)
		}
		r.bundle = bundle

		err := coll.withCurrentBundle(func(current *metricBundle) error {
			if current != bundle {
				return ErrStaleLabelSchema
			}
			if txn != nil {
				_ = txn.admit(operation{counter: func() {
					r.incrementWithExemplar(current.started, joinLabelValues(
						[]string{string(r.typ), r.service, r.method}, r.contextLabels,
					)...)
				}})
			}
			return nil
		})
		if err == nil || attempt >= 2 {
			break
		}
	}
	return r, ctx
}
