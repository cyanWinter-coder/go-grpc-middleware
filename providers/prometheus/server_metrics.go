// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package prometheus

import (
	"sync"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

// ServerMetrics represents a collection of metrics to be registered on a
// Prometheus metrics registry for a gRPC server.
type ServerMetrics struct {
	serverStartedCounter    *prometheus.CounterVec
	serverHandledCounter    *prometheus.CounterVec
	serverStreamMsgReceived *prometheus.CounterVec
	serverStreamMsgSent     *prometheus.CounterVec
	// serverHandledHistogram can be nil.
	serverHandledHistogram *prometheus.HistogramVec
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
	config serverMetricsConfig
}

// NewServerMetrics returns a new ServerMetrics object that has server interceptor methods.
// NOTE: Remember to register ServerMetrics object by using prometheus registry
// e.g. prometheus.MustRegister(myServerMetrics).
func NewServerMetrics(opts ...ServerMetricsOption) *ServerMetrics {
	var config serverMetricsConfig
	config.apply(opts)

	m := &ServerMetrics{
		config:    config,
		lifecycle: newLifecycle(),
	}
	m.bundle = m.buildBundle(newLabelSchema(config.contextLabels))
	m.publish(m.bundle)
	return m
}

// buildBundle creates every server vector from the given schema.
func (m *ServerMetrics) buildBundle(schema *labelSchema) *metricBundle {
	config := m.config
	b := &metricBundle{
		schema: schema,
		started: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_server_started_total",
				Help: "Total number of RPCs started on the server.",
			}), schema.startedLabels(),
		),
		handled: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_server_handled_total",
				Help: "Total number of RPCs completed on the server, regardless of success or failure.",
			}), schema.handledLabels(),
		),
		msgReceived: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_server_msg_received_total",
				Help: "Total number of RPC stream messages received on the server.",
			}), schema.streamLabels(),
		),
		msgSent: prometheus.NewCounterVec(
			*config.counterOpts.apply(&prometheus.CounterOpts{
				Name: "grpc_server_msg_sent_total",
				Help: "Total number of gRPC stream messages sent by the server.",
			}), schema.streamLabels(),
		),
	}
	if config.enableHistogram {
		b.handledHistogram = prometheus.NewHistogramVec(
			histogramOptions(config.histogramOpts).apply(&prometheus.HistogramOpts{
				Name:    "grpc_server_handling_seconds",
				Help:    "Histogram of response latency (seconds) of gRPC that had been application-level handled by the server.",
				Buckets: prometheus.DefBuckets,
			}),
			schema.streamLabels(),
		)
	}
	return b
}

// publish installs b as the current bundle and mirrors its vectors in the
// struct fields kept for compatibility with existing callers and tests.
func (m *ServerMetrics) publish(b *metricBundle) {
	m.serverStartedCounter = b.started
	m.serverHandledCounter = b.handled
	m.serverStreamMsgReceived = b.msgReceived
	m.serverStreamMsgSent = b.msgSent
	m.serverHandledHistogram = b.handledHistogram
	m.contextLabelNames = b.schema.contextLabels
	m.bundle = b
}

// current returns the bundle reporters must resolve against. The returned
// pointer identifies an immutable schema version.
func (m *ServerMetrics) current() *metricBundle {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bundle
}

// SetLabelSchema replaces the dynamic label schema of the collection.
//
// The new schema is built as a new schema version and swapped in atomically.
// Reporters already provisioned under the previous version detect the mismatch
// at their commit point and roll back their uncommitted work, so a schema
// migration never produces duplicate series for the same RPC. Pre-registered
// (empty) series from InitializeMetrics should be called again after a migration.
func (m *ServerMetrics) SetLabelSchema(labelNames ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.buildBundle(newLabelSchema(labelNames))
	m.publish(b)
}

// LabelSchema returns a copy of the current dynamic label names.
func (m *ServerMetrics) LabelSchema() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, len(m.contextLabelNames))
	copy(out, m.contextLabelNames)
	return out
}

// Stop cuts off new metric work and deterministically releases in-flight
// transactions. Any RPC provisioned before Stop is rolled back if it has not
// committed; new RPCs are not reported. It is idempotent.
func (m *ServerMetrics) Stop() {
	m.lifecycle.stop()
}

// Describe sends the super-set of all possible descriptors of metrics
// collected by this Collector to the provided channel and returns once
// the last descriptor has been sent.
func (m *ServerMetrics) Describe(ch chan<- *prometheus.Desc) {
	m.current().describe(ch)
}

// Collect is called by the Prometheus registry when collecting
// metrics. The implementation sends each collected metric via the
// provided channel and returns once the last metric has been sent.
func (m *ServerMetrics) Collect(ch chan<- prometheus.Metric) {
	m.current().collect(ch)
}

// InitializeMetrics initializes all metrics, with their appropriate null
// value, for all gRPC methods registered on a gRPC server. This is useful, to
// ensure that all metrics exist when collecting and querying.
// NOTE: This might add significant cardinality and might not be needed in future version of Prometheus (created timestamp).
func (m *ServerMetrics) InitializeMetrics(server reflection.ServiceInfoProvider) {
	serviceInfo := server.GetServiceInfo()
	b := m.current()
	for serviceName, info := range serviceInfo {
		for _, mInfo := range info.Methods {
			m.preRegisterMethod(b, serviceName, &mInfo)
		}
	}
}

// preRegisterMethod is invoked on Register of a Server, allowing all gRPC services labels to be pre-populated.
func (m *ServerMetrics) preRegisterMethod(b *metricBundle, serviceName string, mInfo *grpc.MethodInfo) {
	methodName := mInfo.Name
	methodType := string(typeFromMethodInfo(mInfo))

	// Create empty context label values for pre-registration
	contextLabels := make([]string, len(b.schema.contextLabels))

	// Build complete label value arrays
	startedLabels := joinLabelValues([]string{methodType, serviceName, methodName}, contextLabels)
	streamLabels := joinLabelValues([]string{methodType, serviceName, methodName}, contextLabels)

	// These are just references (no increments), as just referencing will create the labels but not set values.
	_, _ = b.started.GetMetricWithLabelValues(startedLabels...)
	_, _ = b.msgReceived.GetMetricWithLabelValues(streamLabels...)
	_, _ = b.msgSent.GetMetricWithLabelValues(streamLabels...)
	if b.handledHistogram != nil {
		_, _ = b.handledHistogram.GetMetricWithLabelValues(streamLabels...)
	}
	for _, code := range interceptors.AllCodes {
		handledLabelsWithCode := joinLabelValues([]string{methodType, serviceName, methodName, code.String()}, contextLabels)
		_, _ = b.handled.GetMetricWithLabelValues(handledLabelsWithCode...)
	}
}

// UnaryServerInterceptor is a gRPC server-side interceptor that provides Prometheus monitoring for Unary RPCs.
func (m *ServerMetrics) UnaryServerInterceptor(opts ...Option) grpc.UnaryServerInterceptor {
	return interceptors.UnaryServerInterceptor(&reportable{
		opts:          opts,
		serverMetrics: m,
	})
}

// StreamServerInterceptor is a gRPC server-side interceptor that provides Prometheus monitoring for Streaming RPCs.
func (m *ServerMetrics) StreamServerInterceptor(opts ...Option) grpc.StreamServerInterceptor {
	return interceptors.StreamServerInterceptor(&reportable{
		opts:          opts,
		serverMetrics: m,
	})
}
