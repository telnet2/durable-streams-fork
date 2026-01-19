// Package durablestreams provides a Go client for the Durable Streams protocol
// using cloudwego/hertz as the HTTP client.
//
// Durable Streams is an HTTP-based protocol for creating, appending to, and reading
// from durable, append-only byte streams. It provides a simple, web-native primitive
// for applications requiring ordered, replayable data streams with support for
// catch-up reads and live tailing.
//
// # Quick Start
//
// Create a client and stream:
//
//	client := durablestreams.NewClient()
//	stream := client.Stream("https://example.com/streams/my-stream")
//
//	// Create the stream
//	err := stream.Create(ctx, durablestreams.WithContentType("application/json"))
//
//	// Append data
//	result, err := stream.Append(ctx, []byte(`{"event": "test"}`))
//
//	// Read data
//	it := stream.Read(ctx, durablestreams.WithOffset(durablestreams.StartOffset))
//	defer it.Close()
//
//	for {
//	    chunk, err := it.Next()
//	    if errors.Is(err, durablestreams.Done) {
//	        break
//	    }
//	    // Process chunk.Data
//	}
//
// # Live Tailing
//
// The client supports three live modes:
//   - LiveModeNone: Catch-up only (default)
//   - LiveModeLongPoll: HTTP long-polling
//   - LiveModeSSE: Server-Sent Events
//   - LiveModeAuto: Auto-select based on content type
//
// Example with long-poll:
//
//	it := stream.Read(ctx, durablestreams.WithLive(durablestreams.LiveModeLongPoll))
//	defer it.Close()
//
//	for {
//	    chunk, err := it.Next() // Blocks until data arrives
//	    if err != nil {
//	        break
//	    }
//	    // Process chunk.Data
//	}
//
// # JSON Mode
//
// For JSON streams, use ReadJSON with generics:
//
//	type Event struct {
//	    Type string `json:"type"`
//	    Data string `json:"data"`
//	}
//
//	it := durablestreams.ReadJSON[Event](ctx, stream)
//	defer it.Close()
//
//	for {
//	    batch, err := it.Next()
//	    if errors.Is(err, durablestreams.Done) {
//	        break
//	    }
//	    for _, event := range batch.Items {
//	        fmt.Println(event.Type, event.Data)
//	    }
//	}
//
// # Idempotent Producer
//
// For exactly-once write semantics:
//
//	producer, err := client.IdempotentProducer(streamURL, "order-service-1",
//	    durablestreams.IdempotentProducerConfig{
//	        Epoch:     0,
//	        AutoClaim: true,
//	    })
//	defer producer.Close()
//
//	// Fire-and-forget writes
//	producer.Append([]byte("message 1"))
//	producer.Append([]byte("message 2"))
//
//	// Ensure all messages are delivered
//	err = producer.Flush(ctx)
//
// # Thread Safety
//
// Client and Stream are safe for concurrent use. Iterators (ChunkIterator,
// JSONBatchIterator) are NOT thread-safe and should only be used from a single
// goroutine. IdempotentProducer is thread-safe for Append calls.
//
// # Error Handling
//
// The package defines sentinel errors for common conditions:
//   - Done: Iterator exhausted
//   - ErrStreamNotFound: 404 response
//   - ErrStreamExists: 409 with config mismatch
//   - ErrSeqConflict: Sequence ordering violation
//   - ErrOffsetGone: Offset before retention window
//   - ErrRateLimited: 429 response
//
// Use errors.Is() to check for specific errors:
//
//	if errors.Is(err, durablestreams.ErrStreamNotFound) {
//	    // Handle not found
//	}
package durablestreams
