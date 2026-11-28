// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package prometheus

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Label names that every metric family uses. A dynamic (context) label must not
// reuse one of them: a repeated label name yields duplicate series (or a vector
// that cannot be registered at all) for the same RPC.
const (
	labelGRPCType    = "grpc_type"
	labelGRPCService = "grpc_service"
	labelGRPCMethod  = "grpc_method"
	labelGRPCCode    = "grpc_code"
)

// reservedLabelNames lists the built-in label names of every metric family.
var reservedLabelNames = map[string]struct{}{
	labelGRPCType:    {},
	labelGRPCService: {},
	labelGRPCMethod:  {},
	labelGRPCCode:    {},
}

// labelSchema is the immutable description of the dynamic label layout shared
// by one metrics collection and every reporter it creates.
//
// The vectors are built from the schema's label names and reporters emit values
// in the schema's order. Both sides therefore reference the same immutable
// schema instead of caching independent copies that can drift after a label
// schema migration: a reporter can only commit into the exact schema it
// resolved its labels against. A schema is never modified after construction;
// replacing a collection's schema invalidates (and rolls back) reports made
// under the old one.
type labelSchema struct {
	// contextLabels is the canonical, ordered set of dynamic label names.
	contextLabels []string
}

// newLabelSchema creates a fresh schema for the given context label names. The
// names are canonicalized so that the vectors and the reporters can never
// disagree about how many (and which) dynamic labels a series has.
func newLabelSchema(contextLabels []string) *labelSchema {
	return &labelSchema{
		contextLabels: canonicalContextLabels(contextLabels),
	}
}

// canonicalContextLabels returns a copy of names with empty names, duplicates
// and names reserved by a built-in label removed. Keeping the first occurrence
// makes the result deterministic. Dropping reserved names prevents registering
// a vector with a duplicate label name and prevents a context label from
// shadowing grpc_type/grpc_service/grpc_method/grpc_code, both of which would
// surface as duplicate metrics for the same RPC.
func canonicalContextLabels(names []string) []string {
	out := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		if _, reserved := reservedLabelNames[name]; reserved {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

// contextValues resolves the dynamic label values in schema order. A label that
// the extraction function did not provide (or a nil map) keeps the empty string,
// which is the documented behaviour of WithLabelsFromContext.
func (s *labelSchema) contextValues(labels prometheus.Labels) []string {
	if s == nil || len(s.contextLabels) == 0 {
		return nil
	}
	values := make([]string, len(s.contextLabels))
	for i, name := range s.contextLabels {
		if labels != nil {
			values[i] = labels[name]
		}
	}
	return values
}

// Label names for each metric family, derived from the schema.
func (s *labelSchema) startedLabels() []string {
	return joinLabelNames(baseStartedLabels, s.contextLabels)
}

func (s *labelSchema) handledLabels() []string {
	return joinLabelNames(baseHandledLabels, s.contextLabels)
}

func (s *labelSchema) streamLabels() []string {
	return joinLabelNames(baseStreamLabels, s.contextLabels)
}

// joinLabelNames appends context label names to the built-in names. It always
// allocates a fresh slice so no caller can mutate another family's labels.
func joinLabelNames(base, context []string) []string {
	out := make([]string, 0, len(base)+len(context))
	out = append(out, base...)
	out = append(out, context...)
	return out
}

// joinLabelValues appends the resolved context values to the built-in values.
// It always allocates a fresh slice: append on a shared base could otherwise
// overwrite the backing array used by another label set.
func joinLabelValues(base, context []string) []string {
	return joinLabelNames(base, context)
}

var (
	baseStartedLabels = []string{labelGRPCType, labelGRPCService, labelGRPCMethod}
	baseHandledLabels = []string{labelGRPCType, labelGRPCService, labelGRPCMethod, labelGRPCCode}
	baseStreamLabels  = []string{labelGRPCType, labelGRPCService, labelGRPCMethod}
)

// streamLabelsFor builds the stream label names from a raw context label list.
// It canonicalizes the list first so a caller-constructed histogram can never
// carry duplicate or reserved labels that the rest of the collection rejects.
func streamLabelsFor(contextLabels []string) []string {
	return joinLabelNames(baseStreamLabels, canonicalContextLabels(contextLabels))
}

// metricBundle holds every vector of one metrics kind (server or client) built
// from one schema version. The metrics object and its reporters share the
// bundle instead of each constructing or caching their own vectors.
type metricBundle struct {
	schema *labelSchema

	started *prometheus.CounterVec
	handled *prometheus.CounterVec

	msgReceived *prometheus.CounterVec
	msgSent     *prometheus.CounterVec

	// The following histograms can be nil.
	handledHistogram *prometheus.HistogramVec
	recvHistogram    *prometheus.HistogramVec
	sendHistogram    *prometheus.HistogramVec
}

func (b *metricBundle) describe(ch chan<- *prometheus.Desc) {
	b.started.Describe(ch)
	b.handled.Describe(ch)
	b.msgReceived.Describe(ch)
	b.msgSent.Describe(ch)
	if b.handledHistogram != nil {
		b.handledHistogram.Describe(ch)
	}
	if b.recvHistogram != nil {
		b.recvHistogram.Describe(ch)
	}
	if b.sendHistogram != nil {
		b.sendHistogram.Describe(ch)
	}
}

func (b *metricBundle) collect(ch chan<- prometheus.Metric) {
	b.started.Collect(ch)
	b.handled.Collect(ch)
	b.msgReceived.Collect(ch)
	b.msgSent.Collect(ch)
	if b.handledHistogram != nil {
		b.handledHistogram.Collect(ch)
	}
	if b.recvHistogram != nil {
		b.recvHistogram.Collect(ch)
	}
	if b.sendHistogram != nil {
		b.sendHistogram.Collect(ch)
	}
}
