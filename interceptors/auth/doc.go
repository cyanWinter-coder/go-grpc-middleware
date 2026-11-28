// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

/*
Package auth is a middleware that authenticates incoming gRPC requests.

`auth` a generic server-side auth middleware for gRPC.

# Server Side Auth Middleware

It allows for easy assertion of `:authorization` headers in gRPC calls, be it HTTP Basic auth, or
OAuth2 Bearer tokens.

The middleware takes a user-customizable `AuthFunc`, which can be customized to verify and extract
auth information from the request. The extracted information can be put in the `context.Context` of
handlers downstream for retrieval.

It also allows for per-service implementation overrides of `AuthFunc`. See `ServiceAuthFuncOverride`.

# Authentication Lifecycle

Every call owns exactly one authentication attempt, exposed to `AuthFunc` through the context. The
attempt has three phases, shared by metadata parsing ([AuthFromMD]) and the server interceptors:

  - generate: parsing the auth metadata produces at most one credential. The first credential
    generated stays authoritative; a repeated parse of the same credential returns it, and a
    different one can never replace it.
  - commit: a successful `AuthFunc` result is published at most once. Only the committed context
    reaches the handler.
  - stop: once the handler returns (or authentication fails), the attempt is finalized exactly once.
    Repeated stops are no-ops; transient references and any context derived for the attempt are
    released.

Malformed or repeated auth metadata rolls the uncommitted generation back. It never overwrites an
already committed result, so older authenticated data is preserved when a newer attempt fails.
Because a call can be retried or handled concurrently, at most one result takes effect: late
results, duplicate commits and results arriving after the call was stopped are ignored and cannot
reach the handler.

`AuthFromMD` rejects requests carrying more than one `:authorization` value with
`codes.Unauthenticated`. Accepting the first value would let an extra header travel past the
authentication decision.

Please see examples for simple examples of use.
*/
package auth
