// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package prometheus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

func newTestServerReporter(t *testing.T, m *ServerMetrics, opts ...Option) *reporter {
	t.Helper()
	rep := &reportable{serverMetrics: m, opts: opts}
	r, _ := rep.ServerReporter(context.Background(), interceptors.CallMeta{
		Typ:     interceptors.Unary,
		Service: "test.Service",
		Method:  "Ping",
	})
	return r.(*reporter)
}

// TestDuplicatePostCallCountsOnce verifies the commit point: a repeated report
// for the same RPC (e.g. a duplicate callback) settles exactly once and the
// retry observes the original result.
func TestDuplicatePostCallCountsOnce(t *testing.T) {
	m := NewServerMetrics()
	r := newTestServerReporter(t, m)

	r.PostCall(nil, time.Millisecond)
	r.PostCall(nil, time.Millisecond)

	requireValue(t, 1, m.bundle.handled.WithLabelValues("unary", "test.Service", "Ping", codes.OK.String()))
	requireValue(t, 1, m.bundle.started.WithLabelValues("unary", "test.Service", "Ping"))
}

// TestLateMessageCallbackAfterCommitIsDropped verifies that a message callback
// arriving after the commit point cannot be counted: it has no transaction to
// stage into.
func TestLateMessageCallbackAfterCommitIsDropped(t *testing.T) {
	m := NewServerMetrics()
	r := newTestServerReporter(t, m)

	r.PostCall(nil, time.Millisecond)
	r.PostMsgSend(nil, nil, time.Millisecond)
	r.PostMsgReceive(nil, nil, time.Millisecond)

	requireValue(t, 0, m.bundle.msgSent.WithLabelValues("unary", "test.Service", "Ping"))
	requireValue(t, 0, m.bundle.msgReceived.WithLabelValues("unary", "test.Service", "Ping"))
}

// TestStaleSchemaReportRollsBackAndKeepsLastCompleteState verifies that a report
// prepared under the old label schema is rolled back, that its staged message
// counters never appear, and that the last complete (committed) result survives.
func TestStaleSchemaReportRollsBackAndKeepsLastCompleteState(t *testing.T) {
	m := NewServerMetrics(WithContextLabels("user_id"))

	labelsOld := func(context.Context) prometheus.Labels {
		return prometheus.Labels{"user_id": "alice"}
	}

	// One RPC completes fully under the old schema.
	rOld := newTestServerReporter(t, m, WithLabelsFromContext(labelsOld))
	rOld.PostMsgReceive(nil, nil, time.Millisecond)
	rOld.PostMsgSend(nil, nil, time.Millisecond)
	rOld.PostCall(nil, time.Millisecond)

	// A second RPC is provisioned under the old schema, receives a message, but
	// has not reported yet. Capture its bundle's vectors the way the reporter
	// holds them: the collection struct fields move to the new schema on
	// migration, but the reporter keeps writing to the version it resolved.
	rStale := newTestServerReporter(t, m, WithLabelsFromContext(labelsOld))
	receivedOld := rStale.bundle.msgReceived
	handledOld := rStale.bundle.handled
	rStale.PostMsgReceive(nil, nil, time.Millisecond)

	// Migrate the label schema while the RPC is in flight.
	m.SetLabelSchema("tenant_id")

	// The late report is rolled back: the staged message counter and the
	// terminal handled counter never appear, so the same RPC is not counted
	// under the superseded schema.
	rStale.PostCall(nil, time.Millisecond)

	// The first RPC's complete state is untouched: exactly one received message
	// and one handled counter, both under the old schema.
	requireValue(t, 1, receivedOld.WithLabelValues(
		"unary", "test.Service", "Ping", "alice",
	))
	requireValue(t, 1, handledOld.WithLabelValues(
		"unary", "test.Service", "Ping", codes.OK.String(), "alice",
	))
}

// TestSetLabelSchemaMigratesVectorsAndReporters verifies that after migration
// both the vectors and newly provisioned reporters reference the same schema,
// so the same RPC is not duplicated across label schemas.
func TestSetLabelSchemaMigratesVectorsAndReporters(t *testing.T) {
	m := NewServerMetrics(WithContextLabels("user_id"))
	m.SetLabelSchema("tenant_id")
	assert.Equal(t, []string{"tenant_id"}, m.LabelSchema())

	r := newTestServerReporter(t, m, WithLabelsFromContext(func(context.Context) prometheus.Labels {
		return prometheus.Labels{"tenant_id": "t1"}
	}))
	r.PostMsgReceive(nil, nil, time.Millisecond)
	r.PostCall(nil, time.Millisecond)
	r.PostCall(nil, time.Millisecond) // duplicate

	requireValue(t, 1, m.bundle.handled.WithLabelValues(
		"unary", "test.Service", "Ping", codes.OK.String(), "t1",
	))
}

// TestContextLabelDuplicatesAndReservedNamesAreCanonicalized verifies that a
// misconfiguration cannot produce duplicate series for the same RPC.
func TestContextLabelDuplicatesAndReservedNamesAreCanonicalized(t *testing.T) {
	m := NewServerMetrics(WithContextLabels("grpc_method", "user_id", "user_id", ""))
	assert.Equal(t, []string{"user_id"}, m.LabelSchema())

	r := newTestServerReporter(t, m, WithLabelsFromContext(func(context.Context) prometheus.Labels {
		return prometheus.Labels{"user_id": "u1", "grpc_method": "spoof"}
	}))
	r.PostCall(nil, time.Millisecond)

	requireValue(t, 1, m.bundle.handled.WithLabelValues(
		"unary", "test.Service", "Ping", codes.OK.String(), "u1",
	))
}

// TestStopCutsOffNewWorkAndReleasesInflight verifies shutdown semantics: an RPC
// started before Stop is rolled back, and an RPC admitted after Stop does no
// metric work at all.
func TestStopCutsOffNewWorkAndReleasesInflight(t *testing.T) {
	m := NewServerMetrics()
	rInflight := newTestServerReporter(t, m)
	rInflight.PostMsgReceive(nil, nil, time.Millisecond)

	m.Stop()

	handled := rInflight.bundle.handled
	rInflight.PostCall(nil, time.Millisecond)
	requireValue(t, 0, handled.WithLabelValues(
		"unary", "test.Service", "Ping", codes.OK.String(),
	))

	rAfter := newTestServerReporter(t, m)
	assert.Nil(t, rAfter.txn, "an RPC admitted after Stop provisions no transaction")
	rAfter.PostMsgReceive(nil, nil, time.Millisecond)
	rAfter.PostCall(nil, time.Millisecond)
	requireValue(t, 0, m.bundle.msgReceived.WithLabelValues("unary", "test.Service", "Ping"))
	requireValue(t, 0, m.bundle.handled.WithLabelValues("unary", "test.Service", "Ping", codes.OK.String()))

	// Stop is idempotent and leaves no tracked work behind.
	m.Stop()
	assert.Empty(t, m.lifecycle.active)
}

// TestCommittedRPCIsNotRolledBackByStop verifies that Stop preserves the last
// complete state of an RPC that already committed.
func TestCommittedRPCIsNotRolledBackByStop(t *testing.T) {
	m := NewServerMetrics()
	r := newTestServerReporter(t, m)
	r.PostCall(nil, time.Millisecond)
	m.Stop()

	requireValue(t, 1, m.bundle.handled.WithLabelValues("unary", "test.Service", "Ping", codes.OK.String()))
}

// TestPostCallRefusesAfterSettle ensures the duplicate-report error is stable
// and the stored result is what a retry observes.
func TestPostCallRefusesAfterSettle(t *testing.T) {
	txn := newRPCTxn()
	res, err := txn.commit(time.Millisecond, codes.OK, nil)
	require.NoError(t, err)
	assert.Equal(t, codes.OK, res.Code)

	again, err := txn.commit(time.Millisecond, codes.Internal, nil)
	require.ErrorIs(t, err, ErrRPCSettled)
	assert.Equal(t, codes.OK, again.Code, "the retry must observe the original result")
}

// TestStaleSchemaReportStoresRollbackError verifies that a rolled-back report
// records ErrStaleLabelSchema for replay rather than a generic settled error.
func TestStaleSchemaReportStoresRollbackError(t *testing.T) {
	txn := newRPCTxn()
	_, err := txn.commit(time.Millisecond, codes.OK, func() error { return ErrStaleLabelSchema })
	require.ErrorIs(t, err, ErrStaleLabelSchema)

	_, err = txn.commit(time.Millisecond, codes.OK, nil)
	require.ErrorIs(t, err, ErrRPCSettled)
}

// TestConcurrentPostCallSettlesOnce verifies the single-commit guarantee under
// concurrency: every loser reads the winner's result and the RPC is counted once.
func TestConcurrentPostCallSettlesOnce(t *testing.T) {
	m := NewServerMetrics()
	r := newTestServerReporter(t, m)

	const callers = 16
	errs := make(chan error, callers)
	for range callers {
		go func() {
			_, err := r.txn.commit(time.Millisecond, codes.OK, func() error {
				return m.withCurrentBundle(func(current *metricBundle) error {
					if current != r.bundle {
						return ErrStaleLabelSchema
					}
					r.incrementWithExemplar(current.handled,
						"unary", "test.Service", "Ping", codes.OK.String())
					return nil
				})
			})
			errs <- err
		}()
	}

	success, settled := 0, 0
	for range callers {
		switch err := <-errs; {
		case err == nil:
			success++
		case errors.Is(err, ErrRPCSettled):
			settled++
		}
	}
	assert.Equal(t, 1, success, "exactly one caller commits")
	assert.Equal(t, callers-1, settled, "every other caller observes the settled result")
	requireValue(t, 1, m.bundle.handled.WithLabelValues("unary", "test.Service", "Ping", codes.OK.String()))
}

// TestMigrationAfterInitializeMetricsScrapesCleanly verifies that after a label
// schema migration the freshly pre-registered series are the ones a Prometheus
// scrape sees, with no duplicate sample for one RPC.
func TestMigrationAfterInitializeMetricsScrapesCleanly(t *testing.T) {
	m := NewServerMetrics(WithContextLabels("user_id"))
	m.SetLabelSchema("tenant_id")

	// Pre-register under the new schema, then produce one RPC's result.
	coll := &staticServiceInfoProvider{info: map[string]grpc.ServiceInfo{
		"test.Service": {Methods: []grpc.MethodInfo{{Name: "Ping"}}},
	}}
	m.InitializeMetrics(coll)

	r := newTestServerReporter(t, m, WithLabelsFromContext(func(context.Context) prometheus.Labels {
		return prometheus.Labels{"tenant_id": "t1"}
	}))
	r.PostCall(nil, time.Millisecond)

	// A scrape through the real handler must not error (no duplicate labels)
	// and must contain exactly one handled series for the RPC.
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(m))
	lines := fetchPrometheusLines(t, reg, "grpc_server_handled_total", "test.Service", "Ping", "OK", "t1")
	require.Len(t, lines, 1)
}

type staticServiceInfoProvider struct {
	info map[string]grpc.ServiceInfo
}

func (p *staticServiceInfoProvider) GetServiceInfo() map[string]grpc.ServiceInfo {
	return p.info
}

// TestLongStreamStagingIsBounded verifies that a stream longer than the staging
// cap keeps counting messages while memory stays bounded, and the RPC still
// settles exactly once.
func TestLongStreamStagingIsBounded(t *testing.T) {
	m := NewServerMetrics()
	rep := &reportable{serverMetrics: m}
	r, _ := rep.ServerReporter(context.Background(), interceptors.CallMeta{
		Typ:     interceptors.ServerStream,
		Service: "test.Service",
		Method:  "List",
	})
	rr := r.(*reporter)

	const messages = maxPendingOperations + 100
	for range messages {
		rr.PostMsgSend(nil, nil, time.Millisecond)
	}
	rr.PostCall(nil, time.Millisecond)
	rr.PostCall(nil, time.Millisecond) // duplicate

	requireValue(t, messages, m.bundle.msgSent.WithLabelValues(
		"server_stream", "test.Service", "List",
	))
	requireValue(t, 1, m.bundle.handled.WithLabelValues(
		"server_stream", "test.Service", "List", codes.OK.String(),
	))
}

// TestAdmissionAfterStopDoesNotCount verifies that admission is atomic with
// respect to Stop: a transaction rolled back by Stop cannot increment the
// started counter afterwards.
func TestAdmissionAfterStopDoesNotCount(t *testing.T) {
	m := NewServerMetrics()
	rep := &reportable{serverMetrics: m}
	r, _ := rep.ServerReporter(context.Background(), interceptors.CallMeta{
		Typ:     interceptors.Unary,
		Service: "test.Service",
		Method:  "Ping",
	})
	rr := r.(*reporter)
	require.NotNil(t, rr.txn)

	// Provisioning admitted the RPC before Stop, so exactly one started sample exists.
	requireValue(t, 1, m.bundle.started.WithLabelValues("unary", "test.Service", "Ping"))

	m.Stop()
	ok := rr.txn.admit(operation{counter: func() {
		rr.incrementWithExemplar(m.bundle.started, "unary", "test.Service", "Ping")
	}})
	assert.False(t, ok, "admission must be refused once Stop rolled the transaction back")
	requireValue(t, 1, m.bundle.started.WithLabelValues("unary", "test.Service", "Ping"))
}
