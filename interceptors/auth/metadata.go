// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package auth

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	grpcMetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	headerAuthorize = "authorization"
)

// credential is the single authentication credential generated from the request
// metadata. It is comparable so that the state can recognize a repeated parse
// of the same credential instead of treating it as a conflicting one.
type credential struct {
	scheme string
	token  string
}

// AuthFromMD is a helper function for extracting the :authorization header from the gRPC metadata of the request.
//
// It expects the `:authorization` header to be of a certain scheme (e.g. `basic`, `bearer`), in a
// case-insensitive format (see rfc2617, sec 1.2). If no such authorization is found, the token
// is of wrong scheme, or the metadata carries more than one authorization value, an error with
// gRPC status `Unauthenticated` is returned.
//
// When called from an AuthFunc running under UnaryServerInterceptor or StreamServerInterceptor,
// the parsed credential is staged in the call's authentication state. Exactly one credential may
// be generated per call: a repeated parse with the same credential returns it again, while a
// different or malformed one is rejected without overwriting the credential generated first.
// The state is finalized by the interceptor, so this function never needs an explicit cleanup.
func AuthFromMD(ctx context.Context, expectedScheme string) (string, error) {
	st := authStateFromContext(ctx)
	if st == nil {
		cred, _, err := credentialFromMD(ctx, expectedScheme)
		return cred.token, err
	}

	// A rejected or stopped attempt must not generate a new result: its outcome
	// is already decided and a late parse can not change it.
	if genErr := st.generationErr(); genErr != nil {
		return "", genErr
	}
	// The first generated credential stays authoritative. Repeated parsing
	// returns it instead of replacing it with a newer result.
	if cred, ok := st.stagedCredential(); ok {
		if !strings.EqualFold(cred.scheme, expectedScheme) {
			return "", status.Error(codes.Unauthenticated, "Request unauthenticated with "+expectedScheme)
		}
		return cred.token, nil
	}
	if st.committed() {
		// Parsing metadata is still a pure read for callers running after the
		// authentication result committed (e.g. a handler re-reading the header).
		cred, _, err := credentialFromMD(ctx, expectedScheme)
		return cred.token, err
	}

	cred, malformed, err := credentialFromMD(ctx, expectedScheme)
	if err != nil {
		// Malformed or repeated auth metadata rolls the generation back: the
		// attempt can no longer commit, even if the AuthFunc ignores this error.
		// Missing or differently-schemed headers are ordinary failures, so an
		// AuthFunc that authenticates another way still works.
		if malformed {
			st.reject(err)
		}
		return "", err
	}
	if !st.stage(cred) {
		// A concurrent parse generated a different credential first. Never let the
		// losing parse overwrite the result that was generated first.
		if genErr := st.generationErr(); genErr != nil {
			return "", genErr
		}
		if first, ok := st.stagedCredential(); ok {
			if !strings.EqualFold(first.scheme, expectedScheme) {
				return "", status.Error(codes.Unauthenticated, "Request unauthenticated with "+expectedScheme)
			}
			return first.token, nil
		}
		return "", status.Error(codes.Unauthenticated, "Request unauthenticated with "+expectedScheme)
	}
	return cred.token, nil
}

// authorizationValues returns every incoming value of the authorization header.
//
// All repeated values of the header must be validated together: gRPC collects
// them under the same logical key, so checking only the first one would accept
// a request that carries an additional credential.
func authorizationValues(ctx context.Context) []string {
	return grpcMetadata.ValueFromIncomingContext(ctx, headerAuthorize)
}

func credentialFromMD(ctx context.Context, expectedScheme string) (credential, bool, error) {
	vals := authorizationValues(ctx)
	if len(vals) == 0 {
		return credential{}, false, status.Error(codes.Unauthenticated, "Request unauthenticated with "+expectedScheme)
	}
	if len(vals) > 1 {
		// A repeated authorization header is malformed exactly like a malformed
		// one: accepting the first value would let an extra header bypass the
		// authentication decision.
		return credential{}, true, status.Error(codes.Unauthenticated, "Request unauthenticated with "+expectedScheme+": multiple authorization headers")
	}
	scheme, token, found := strings.Cut(vals[0], " ")
	if !found {
		return credential{}, true, status.Error(codes.Unauthenticated, "Bad authorization string")
	}
	if !strings.EqualFold(scheme, expectedScheme) {
		return credential{}, false, status.Error(codes.Unauthenticated, "Request unauthenticated with "+expectedScheme)
	}
	return credential{scheme: scheme, token: token}, false, nil
}
