// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package auth

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// authPhase is the lifecycle phase of a single authentication attempt.
//
// An attempt is generated together with the interceptor invocation, commits at
// most one authenticated context, and is stopped exactly once when the call
// finishes. Only a committed attempt may reach the handler.
type authPhase uint8

const (
	// phasePending is the generate phase: metadata may still be parsed and the
	// authentication result is not visible to the handler yet.
	phasePending authPhase = iota
	// phaseCommitted is the commit phase: the single winning result is visible.
	phaseCommitted
	// phaseRejected is entered when authentication failed while the attempt was
	// still pending. The attempt stays uncommitted.
	phaseRejected
	// phaseStopped is the terminal stop phase. No further transition is possible.
	phaseStopped
)

var (
	// errCommitAfterStop is returned to a result that arrives after the call was
	// finalized. It is a late response and must not reach the handler.
	errCommitAfterStop = status.Error(codes.Canceled, "authentication attempt already stopped")
	// errCommitTwice is returned to every commit after the first one. The first
	// committed result is the only one allowed to take effect.
	errCommitTwice = status.Error(codes.Canceled, "authentication attempt already committed")
	// errRejected is returned by a parse that runs after the attempt failed.
	errRejected = status.Error(codes.Unauthenticated, "authentication attempt already rejected")
)

// authState owns the single authentication result of one call.
//
// It is the invariant shared by metadata parsing (AuthFromMD generates the
// credential it parsed) and the server interceptors (only a successful AuthFunc
// may commit). Its transitions are:
//
//   - generate: pending -> pending, for exactly one credential. A generated
//     credential is never replaced, so a repeated or losing parse can not
//     overwrite older data.
//   - commit: pending -> committed, at most once. A late result (parent context
//     done or attempt stopped) never wins.
//   - reject: pending -> rejected. An uncommitted credential is discarded,
//     because malformed or repeated metadata rolls the generation back; a
//     committed result is never touched, so old data survives a new failure.
//   - stop: any -> stopped, idempotent. The attempt context is cancelled and
//     transient references are dropped exactly once.
//
// The state is safe for concurrent use.
type authState struct {
	mu      sync.Mutex
	phase   authPhase
	ctx     context.Context
	cancel  context.CancelFunc
	handler context.Context
	cred    credential
	hasCred bool
	err     error
}

// authStateKey is the context key under which the in-flight attempt is exposed
// to AuthFunc. It is unexported: the state is an implementation detail of the
// metadata helper and the interceptors.
type authStateKey struct{}

// newAuthState generates the attempt: it derives the context the auth function
// runs under and records the parent used to detect late results. The derived
// context is the attempt-scoped resource released by stop.
func newAuthState(parent context.Context) *authState {
	ctx, cancel := context.WithCancel(parent)
	return &authState{ctx: ctx, cancel: cancel}
}

func withAuthState(ctx context.Context, st *authState) context.Context {
	return context.WithValue(ctx, authStateKey{}, st)
}

func authStateFromContext(ctx context.Context) *authState {
	st, _ := ctx.Value(authStateKey{}).(*authState)
	return st
}

// stage generates the credential parsed from the auth metadata. It reports
// false when the attempt is already terminal or when a different credential was
// generated before: the first generated credential stays authoritative, so a
// later parse can not replace it.
func (s *authState) stage(c credential) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != phasePending {
		return false
	}
	if s.hasCred && s.cred != c {
		return false
	}
	s.cred = c
	s.hasCred = true
	return true
}

// commit publishes the handler context produced by a successful AuthFunc. It
// returns nil only for the single result that wins. A done attempt context means
// the response arrived too late, so the attempt is rejected instead of
// committing a result nobody is waiting for.
func (s *authState) commit(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.phase {
	case phasePending:
	case phaseCommitted:
		return errCommitTwice
	case phaseRejected:
		if s.err != nil {
			return s.err
		}
		return errRejected
	default: // phaseStopped
		return errCommitAfterStop
	}

	if err := s.ctx.Err(); err != nil {
		s.phase = phaseRejected
		s.err = status.FromContextError(err).Err()
		return s.err
	}
	if ctx == nil {
		// A nil handler context would panic downstream. Reject it instead of
		// publishing it as the winning result.
		s.phase = phaseRejected
		s.err = status.Error(codes.Internal, "authentication returned a nil context")
		return s.err
	}
	s.phase = phaseCommitted
	s.handler = ctx
	return nil
}

// reject rolls back the attempt while it is still uncommitted. A credential
// generated by an earlier parse is discarded with it: incomplete commits never
// survive a failure. A result that already committed is left untouched, so old
// data is not overwritten by a newer failure.
func (s *authState) reject(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != phasePending {
		return
	}
	if err == nil {
		err = status.Error(codes.Unauthenticated, "authentication failed")
	}
	s.phase = phaseRejected
	s.err = err
	s.cred = credential{}
	s.hasCred = false
}

// stop finalizes the attempt. It is idempotent: repeated or concurrent calls
// transition to the terminal phase exactly once, cancel the attempt context and
// drop transient references exactly once. The auth package creates no temporary
// files or background goroutines of its own; the attempt context is the only
// resource, and cancelling it stops work an AuthFunc may have started from it.
func (s *authState) stop() {
	s.mu.Lock()
	if s.phase == phaseStopped {
		s.mu.Unlock()
		return
	}
	s.phase = phaseStopped
	s.handler = nil
	s.cred = credential{}
	s.hasCred = false
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
}

// committed reports whether the attempt committed its single result.
func (s *authState) committed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.phase == phaseCommitted
}

// stopped reports whether the attempt reached its terminal phase.
func (s *authState) stopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.phase == phaseStopped
}

// handlerContext returns the committed handler context, or nil while the
// attempt is not committed or after it was stopped.
func (s *authState) handlerContext() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != phaseCommitted {
		return nil
	}
	return s.handler
}

// generationErr reports why the attempt may not generate a credential any more.
// Only the generate phase allows it; after a rejection or stop a late parse must
// fail rather than start a new result.
func (s *authState) generationErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.phase {
	case phasePending, phaseCommitted:
		return nil
	case phaseRejected:
		if s.err != nil {
			return s.err
		}
		return errRejected
	default: // phaseStopped
		return errCommitAfterStop
	}
}

// stagedCredential returns the credential generated by the metadata parse.
func (s *authState) stagedCredential() (credential, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cred, s.hasCred
}
