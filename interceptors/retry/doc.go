// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

/*
Package retry provides client-side request retry logic for gRPC.

# Client-Side Request Retry Interceptor

It allows for automatic retry, inside the generated gRPC code of requests based on the gRPC status
of the reply. It supports unary (1:1), and server stream (1:n) requests.

By default the interceptors *are disabled*, preventing accidental use of retries. You can easily
override the number of retries (setting them to more than 0) with a `grpc.ClientOption`, e.g.:

	myclient.Ping(ctx, goodPing, grpc_retry.WithMax(5))

Other default options are: retry on `ResourceExhausted` and `Unavailable` gRPC codes, use a 50ms
linear backoff with 10% jitter.

For chained interceptors, the retry interceptor will call every interceptor that follows it
whenever when a retry happens.

# Retry Lifecycle

A single logical call has one shared attempt budget. When retry interceptors are nested in a
chain, every layer draws attempts from the budget created by the outermost layer, so the limits
are not multiplied per layer. Use WithAttemptCallback to observe the lifecycle: its start and
end hooks are always invoked in pairs for every attempt, including attempts that fail while a
stream is being (re)established. This makes the callbacks safe for accounting that must be
balanced, such as per-attempt budgets or resources of interceptors further down the chain.

Cancelling the call context aborts the pending backoff immediately and prevents any further
attempt. Streams replaced by a retry, and streams whose reestablishment fails, are closed so
that no connection outlives its attempt.

Please see examples for more advanced use.
*/
package retry
