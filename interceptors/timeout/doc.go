// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

/*
Package timeout is middleware that bounds gRPC calls with a timeout and gives
deadline, cancellation and handler completion a single explicit terminal state.

# Client Side Timeout Middleware

UnaryClientInterceptor sets a deadline on the outgoing request context.

# Server Side Timeout Middleware

UnaryServerInterceptor and StreamServerInterceptor bound each call with a
timeout. The timeout, the transport's client-cancellation signal and the
handler result converge on one commit point, so every call ends in exactly one
terminal state: success, business failure, deadline exceeded or canceled. A
client cancel that arrives after the server deadline is rejected and cannot
overwrite the committed result.

For cross-request lifecycle control, create a Manager with NewManager and use
the WithManager interceptor variants. A Manager coalesces concurrent duplicate
requests onto one execution, optionally reuses recent successful results, and
on Shutdown closes the entry point, signals in-flight calls and waits for them
to settle. All cleanup operations are idempotent and safe to repeat.

Please see examples for simple examples of use.
*/
package timeout
