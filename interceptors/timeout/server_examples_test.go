// Copyright (c) The go-grpc-middleware Authors.
// Licensed under the Apache License 2.0.

package timeout_test

import (
	"log"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/timeout"
	"google.golang.org/grpc"
)

// Initialization shows a gRPC server whose calls are bounded by a timeout.
func Example_unaryServerInterceptor() {
	_ = grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			// Every unary call gets an explicit, server-side deadline.
			timeout.UnaryServerInterceptor(200*time.Millisecond),
		),
		grpc.ChainStreamInterceptor(
			timeout.StreamServerInterceptor(time.Second),
		),
	)
}

// Initialization with a Manager shows duplicate-request coalescing, result
// reuse and orderly shutdown of the entry point.
func Example_manager() {
	manager := timeout.NewManager(
		// Reuse successful results for repeated requests for one second.
		timeout.WithResultCacheTTL(time.Second),
	)
	// Stop accepting new calls and wait for in-flight calls to settle on exit.
	defer func() {
		if err := manager.Close(); err != nil {
			log.Fatal(err)
		}
	}()

	_ = grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			timeout.UnaryServerInterceptorWithManager(manager, 200*time.Millisecond),
		),
	)
}
