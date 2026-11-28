// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package coordinated_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/validator/coordinated"
)

// message implements the validator.Validator convention used by generated
// protoc-gen-validate messages.
type message struct{ valid bool }

func (m *message) Validate(bool) error {
	if !m.valid {
		return errors.New("field is invalid")
	}
	return nil
}

// This example shows the receive -> validate -> invoke lifecycle and how a
// validation failure leaves the prior state inspectable while handing the
// caller a processable error.
func ExampleCoordinator() {
	coord := coordinated.New()
	defer coord.Close()

	validate := func(_ context.Context, req any) error {
		return req.(*message).Validate(false)
	}
	invoke := func(_ context.Context, req any) (any, error) {
		return "handled:" + fmt.Sprint(req), nil
	}

	// Happy path.
	if _, err := coord.Execute(context.Background(), "req-1",
		&message{valid: true}, validate, invoke); err != nil {
		fmt.Println("unexpected error:", err)
	}
	if history, ok := coord.History("req-1"); ok {
		for _, c := range history {
			fmt.Println(c.State)
		}
	}

	// Validation failure: state retained, processable error returned.
	_, err := coord.Execute(context.Background(), "req-2",
		&message{valid: false}, validate, invoke)
	var ve *coordinated.ValidationError
	if errors.As(err, &ve) {
		fmt.Println("validation failed at seq", ve.Seq)
	}
	if state, ok := coord.CurrentState("req-2"); ok {
		fmt.Println("retained state:", state)
	}

	// Output:
	// received
	// validating
	// invoking
	// succeeded
	// validation failed at seq 6
	// retained state: validation_failed
}
