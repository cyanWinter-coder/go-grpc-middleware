// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

/*
Package prometheus provides a standalone interceptor for metrics. It's next iteration of deprecated https://github.com/grpc-ecosystem/go-grpc-prometheus.
See https://github.com/grpc-ecosystem/go-grpc-middleware/tree/main/examples for example.

# Request Lifecycle

A request -> metrics labels -> report is one operation with a single commit
point. The per-RPC reporter and the metrics collection it writes to share one
immutable, versioned label schema, so both sides always reference the same
label layout instead of caching different answers for the same RPC. Callbacks
that belong to the RPC (message counters) are staged by the reporter and
published together with the terminal handled counter when the RPC reports.
External readers therefore only observe completed results.

If a report is prepared under a label schema that the collection has since
replaced (see [ServerMetrics.SetLabelSchema] and
[ClientMetrics.SetLabelSchema]), the uncommitted work is rolled back and the
last complete state is preserved: a label schema migration does not double
count an in-flight RPC. A repeated request or a late callback settles at most
once; any later report of the same RPC returns the original result.

Stopping a collection with [ServerMetrics.Stop] or [ClientMetrics.Stop] cuts
off new work and deterministically releases transactions that were allocated
before the stop.
*/
package prometheus
