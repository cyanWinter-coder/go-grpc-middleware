// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The interfaces below mirror the ones in the validator package so messages
// generated for protoc-gen-validate / go-proto-validators validate identically
// whether they pass through the classic or the coordinated interceptor.
type validateAller interface {
	ValidateAll() error
}

type validator interface {
	Validate(all bool) error
}

type validatorLegacy interface {
	Validate() error
}

// defaultValidate returns a ValidateFunc matching validator.UnaryServerInterceptor
// semantics, including the InvalidArgument status conversion and the optional
// raw-error callback.
func defaultValidate(o *InterceptorOptions) ValidateFunc {
	return func(ctx context.Context, req any) error {
		var err error
		if o.FailFast {
			switch v := req.(type) {
			case validatorLegacy:
				err = v.Validate()
			case validator:
				err = v.Validate(false)
			}
		} else {
			switch v := req.(type) {
			case validateAller:
				err = v.ValidateAll()
			case validator:
				err = v.Validate(true)
			case validatorLegacy:
				err = v.Validate()
			}
		}
		if err == nil {
			return nil
		}
		if o.OnValidationErr != nil {
			o.OnValidationErr(ctx, err)
		}
		return status.Error(codes.InvalidArgument, err.Error())
	}
}

// newRequestID generates a process-unique random ID for calls without an
// x-request-id metadata value.
func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// rand.Read failing on /dev/urandom is not actionable; fall back to a
		// fixed prefix so callers still get a non-empty, valid key.
		return "req-unknown"
	}
	return "req-" + hex.EncodeToString(b[:])
}

func uitoa(n uint64) string {
	return strconv.FormatUint(n, 10)
}
