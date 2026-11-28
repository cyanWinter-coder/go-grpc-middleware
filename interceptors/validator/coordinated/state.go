// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated

import "fmt"

// State is the lifecycle stage of a request tracked by the coordinator.
//
// The happy path is Received -> Validating -> Invoking -> Succeeded.
// Validation moves Received -> Validating -> ValidationFailed, which is
// terminal: the previously observed state (Received, then Validating) is
// retained in the commit history and is never overwritten by a later attempt
// because failed requests cannot be retried.
type State int

const (
	// StateUnknown is the zero value; no attempt has been observed yet.
	StateUnknown State = iota
	// StateReceived means an execution attempt has registered the request.
	StateReceived
	// StateValidating means the validator interceptor/option is running.
	StateValidating
	// StateValidationFailed means validation rejected the request.
	StateValidationFailed
	// StateInvoking means validation passed and the handler is running.
	StateInvoking
	// StateSucceeded means the handler completed without error.
	StateSucceeded
	// StateFailed means the handler (or a transient stage) returned an error.
	StateFailed
	// StateCanceled means the request context was canceled or the coordinator
	// was shut down before the request reached a terminal stage.
	StateCanceled
)

// Terminal reports whether no further transition is possible from this state.
func (s State) Terminal() bool {
	switch s {
	case StateValidationFailed, StateSucceeded, StateFailed, StateCanceled:
		return true
	default:
		return false
	}
}

// String returns a stable, human-readable name used in logs and error messages.
func (s State) String() string {
	switch s {
	case StateUnknown:
		return "unknown"
	case StateReceived:
		return "received"
	case StateValidating:
		return "validating"
	case StateValidationFailed:
		return "validation_failed"
	case StateInvoking:
		return "invoking"
	case StateSucceeded:
		return "succeeded"
	case StateFailed:
		return "failed"
	case StateCanceled:
		return "canceled"
	default:
		return fmt.Sprintf("state(%d)", int(s))
	}
}

// allowedTransitions enumerates the single legal successor of each state.
// Keeping the table in one place makes the receive -> validate -> invoke
// acceptance path explicit and rejects any out-of-order transition instead of
// silently applying a stale result.
var allowedTransitions = map[State]map[State]bool{
	StateUnknown: {
		StateReceived: true,
	},
	StateReceived: {
		StateValidating: true,
		StateCanceled:   true,
	},
	StateValidating: {
		StateValidationFailed: true,
		StateInvoking:         true,
		StateCanceled:         true,
	},
	StateValidationFailed: {},
	StateInvoking: {
		StateSucceeded: true,
		StateFailed:    true,
		StateCanceled:  true,
	},
	StateSucceeded: {},
	StateFailed: {
		// A transient handler failure is retryable through Coordinator.Retry,
		// which re-arms the entry and restarts the lifecycle at Received.
		// Execute itself never performs this transition automatically.
		StateReceived: true,
	},
	StateCanceled: {},
}

// canTransition reports whether moving from -> to is part of the legal
// receive -> validate -> invoke lifecycle.
func canTransition(from, to State) bool {
	return allowedTransitions[from][to]
}
