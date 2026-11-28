// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package prometheus

import (
	"sync"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
)

// ClientMetrics represents a collection of metrics to be registered on a
// Prometheus metrics registry for a gRPC client.
type ClientMetrics struct {
	clientStartedCounter    *prometheus.CounterVec
	clientHandledCounter    *prometheus.CounterVec
	clientStreamMsgReceived *prometheus.CounterVec
	clientStreamMsgSent     *prometheus.CounterVec

	// clientHandledHistogram can be nil
	clientHandledHistogram *prometheus.HistogramVec
	// clientStreamRecvHistogram can be nil
	clientStreamRecvHistogram *prometheus.HistogramVec
	// clientStreamSendHistogram can be nil
	clientStreamSendHistogram *prometheus.HistogramVec

	// contextLabelNames stores the names of context labels
	contextLabelNames []string

	// mu guards the bundle, the vectors above and lifecycle against a
	// concurrent SetLabelSchema or Stop.
	mu sync.RWMutex
	// bundle is the current label schema together with every vector built from
	// it. Reporters resolve against this pointer and may only commit while it is
	// still current.
	bundle *metricBundle
	// lifecycle tracks in-flight RPC transactions so Stop can cut off new work
	// and release allocated state.
	lifecycle *lifecycle
	// config is retained so a label schema migration can rebuild the same
	// metric families under the new labels.
	config clientMetricsConfig
}

// NewClientMetrics returns a new ClientMetrics object.
// NOTE: Remember to register ClientMetrics object using prometheus registry
// e.g. prometheus.MustRegister(myClientMetrics).
func NewClientMetrics(opts ...ClientMetricsOption) *ClientMetrics {
	config := &clientMetricsConfig{
		clientHandledHistogramFn:    func([]string) *prometheus.HistogramVec { return nil },
		clientStreamRecvHistogramFn: func([]string) *prometheus.HistogramVec { return nil },
		clientStreamSendHistogramFn: func([]string) *prometheus.HistogramVec { return nil },
	}
	config.apply(opts)

	m := &ClientMetrics{
		config:    *config,
		lifecycle: newLifecycle(),
	}
	m.bundle = m.buildBundle(newLabelSchema(config.contextLabels))
	m.publish(m.bundle)
	return m
}

// buildBundle creates every client vector from the given schema.
func (m *ClientMetrics) buildBundle(schema *labelSchema) *metricBundle {
	config := m.config
	b := &metricBundle{
		schema: schema,
		started: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_client_started_total",
				Help: "Total number of RPCs started on the client.",
			}), schema.startedLabels(),
		),
		handled: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_client_handled_total",
				Help: "Total number of RPCs completed by the client, regardless of success or failure.",
			}), schema.handledLabels(),
		),
		msgReceived: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_client_msg_received_total",
				Help: "Total number of RPC stream messages received by the client.",
			}), schema.streamLabels(),
		),
		msgSent: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_client_msg_sent_total",
				Help: "Total number of gRPC stream messages sent by the client.",
			}), schema.streamLabels(),
		),
	}
	// The histogram constructors receive the schema's context label names, so
	// every vector of the bundle and every reporter that resolves against it
	// share one label layout.
	if config.clientHandledHistogramFn != nil {
		b.handledHistogram = config.clientHandledHistogramFn(schema.contextLabels)
	}
	if config.clientStreamRecvHistogramFn != nil {
		b.recvHistogram = config.clientStreamRecvHistogramFn(schema.contextLabels)
	}
	if config.clientStreamSendHistogramFn != nil {
		b.sendHistogram = config.clientStreamSendHistogramFn(schema.contextLabels)
	}
	return b
}

// publish installs b as the current bundle and mirrors its vectors in the
// struct fields kept for compatibility with existing callers and tests.
func (m *ClientMetrics) publish(b *metricBundle) {
	m.clientStartedCounter = b.started
	m.clientHandledCounter = b.handled
	m.clientStreamMsgReceived = b.msgReceived
	m.clientStreamMsgSent = b.msgSent
	m.clientHandledHistogram = b.handledHistogram
	m.clientStreamRecvHistogram = b.recvHistogram
	m.clientStreamSendHistogram = b.sendHistogram
	m.contextLabelNames = b.schema.contextLabels
	m.bundle = b
}

// current returns the bundle reporters must resolve against. The returned
// pointer identifies an immutable schema version.
func (m *ClientMetrics) current() *metricBundle {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bundle
}

// SetLabelSchema replaces the dynamic label schema of the collection.
//
// The new schema is built as a new schema version and swapped in atomically.
// Reporters already provisioned under the previous version detect the mismatch
// at their commit point and roll back their uncommitted work, so a schema
// migration never produces duplicate series for the same RPC.
func (m *ClientMetrics) SetLabelSchema(labelNames ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publish(m.buildBundle(newLabelSchema(labelNames)))
}

// LabelSchema returns a copy of the current dynamic label names.
func (m *ClientMetrics) LabelSchema() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, len(m.contextLabelNames))
	copy(out, m.contextLabelNames)
	return out
}

// Stop cuts off new metric work and deterministically releases in-flight
// transactions. Any RPC provisioned before Stop is rolled back if it has not
// committed; new RPCs are not reported. It is idempotent.
func (m *ClientMetrics) Stop() {
	m.lifecycle.stop()
}

// Describe sends the super-set of all possible descriptors of metrics
// collected by this Collector to the provided channel and returns once
// the last descriptor has been sent.
func (m *ClientMetrics) Describe(ch chan<- *prometheus.Desc) {
	m.current().describe(ch)
}

// Collect is called by the Prometheus registry when collecting
// metrics. The implementation sends each collected metric via the
// provided channel and returns once the last metric has been sent.
func (m *ClientMetrics) Collect(ch chan<- prometheus.Metric) {
	m.current().collect(ch)
}

// UnaryClientInterceptor is a gRPC client-side interceptor that provides Prometheus monitoring for Unary RPCs.
func (m *ClientMetrics) UnaryClientInterceptor(opts ...Option) grpc.UnaryClientInterceptor {
	return interceptors.UnaryClientInterceptor(&reportable{
		opts:          opts,
		clientMetrics: m,
	})
}

// StreamClientInterceptor is a gRPC client-side interceptor that provides Prometheus monitoring for Streaming RPCs.
func (m *ClientMetrics) StreamClientInterceptor(opts ...Option) grpc.StreamClientInterceptor {
	return interceptors.StreamClientInterceptor(&reportable{
		opts:          opts,
		clientMetrics: m,
	})
}
