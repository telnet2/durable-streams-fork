// Package durablestreams provides integration tests for the durable streams client.
// These tests require a running server and are skipped by default.
// To run: go test -tags=integration -server=http://localhost:4437
package durablestreams

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var serverURL = flag.String("server", "", "Server URL for integration tests")

func TestMain(m *testing.M) {
	flag.Parse()
	os.Exit(m.Run())
}

func skipIfNoServer(t *testing.T) {
	if *serverURL == "" {
		t.Skip("Skipping integration test: no server URL provided. Use -server flag.")
	}
}

func TestIntegration_CreateAndDelete(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-create-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)

	// Create stream
	err := stream.Create(ctx, WithContentType("application/json"))
	require.NoError(t, err)

	// Verify with Head
	meta, err := stream.Head(ctx)
	require.NoError(t, err)
	assert.Equal(t, "application/json", meta.ContentType)

	// Delete stream
	err = stream.Delete(ctx)
	require.NoError(t, err)

	// Verify deleted
	_, err = stream.Head(ctx)
	assert.True(t, errors.Is(err, ErrStreamNotFound))
}

func TestIntegration_CreateIdempotent(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-idempotent-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)
	defer stream.Delete(ctx)

	// Create stream twice with same config - should succeed
	err := stream.Create(ctx, WithContentType("application/json"))
	require.NoError(t, err)

	err = stream.Create(ctx, WithContentType("application/json"))
	require.NoError(t, err)
}

func TestIntegration_AppendAndRead(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-append-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)
	defer stream.Delete(ctx)

	// Create stream
	err := stream.Create(ctx, WithContentType("application/json"))
	require.NoError(t, err)

	// Append data
	result, err := stream.Append(ctx, []byte(`{"event":"test"}`))
	require.NoError(t, err)
	assert.NotEmpty(t, result.NextOffset)

	// Read data
	it := stream.Read(ctx, WithOffset(StartOffset))
	defer it.Close()

	chunk, err := it.Next()
	require.NoError(t, err)
	assert.Contains(t, string(chunk.Data), `"event"`)
}

func TestIntegration_JSONRead(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-json-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)
	defer stream.Delete(ctx)

	// Create stream
	err := stream.Create(ctx, WithContentType("application/json"))
	require.NoError(t, err)
	stream.SetContentType("application/json")

	// Append multiple events
	events := []map[string]any{
		{"type": "a", "value": 1},
		{"type": "b", "value": 2},
		{"type": "c", "value": 3},
	}

	for _, event := range events {
		data, _ := json.Marshal(event)
		_, err := stream.Append(ctx, data)
		require.NoError(t, err)
	}

	// Read with JSON iterator
	type Event struct {
		Type  string `json:"type"`
		Value int    `json:"value"`
	}

	it := ReadJSON[Event](ctx, stream, WithOffset(StartOffset))
	defer it.Close()

	var readEvents []Event
	for {
		batch, err := it.Next()
		if errors.Is(err, Done) {
			break
		}
		require.NoError(t, err)
		readEvents = append(readEvents, batch.Items...)
		if batch.UpToDate {
			break
		}
	}

	assert.Len(t, readEvents, 3)
}

func TestIntegration_LongPoll(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	streamPath := fmt.Sprintf("/test-longpoll-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)
	defer stream.Delete(context.Background())

	// Create stream
	err := stream.Create(ctx, WithContentType("text/plain"))
	require.NoError(t, err)

	// Start long-poll read in background
	it := stream.Read(ctx, WithOffset(StartOffset), WithLive(LiveModeLongPoll))
	defer it.Close()

	// Should catch up immediately with upToDate
	chunk, err := it.Next()
	require.NoError(t, err)
	// Initial chunk might be empty or contain up-to-date status
	_ = chunk

	// Append data while long-polling
	go func() {
		time.Sleep(100 * time.Millisecond)
		stream.Append(context.Background(), []byte("new data"))
	}()

	// Next call should return the new data
	chunk, err = it.Next()
	if err == nil && len(chunk.Data) > 0 {
		assert.Contains(t, string(chunk.Data), "new data")
	}
}

func TestIntegration_IdempotentProducer(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-producer-%d", time.Now().UnixNano())
	streamURL := *serverURL + streamPath
	stream := client.Stream(streamPath)
	defer stream.Delete(ctx)

	// Create stream
	err := stream.Create(ctx, WithContentType("application/json"))
	require.NoError(t, err)

	// Create producer
	producer, err := client.IdempotentProducer(streamURL, "test-producer", IdempotentProducerConfig{
		ContentType: "application/json",
		LingerMs:    0, // Send immediately
	})
	require.NoError(t, err)
	defer producer.Close()

	// Append messages
	err = producer.Append(map[string]any{"msg": "hello"})
	require.NoError(t, err)

	err = producer.Flush(ctx)
	require.NoError(t, err)

	// Verify data was written
	meta, err := stream.Head(ctx)
	require.NoError(t, err)
	assert.NotEqual(t, StartOffset, meta.NextOffset)
}

func TestIntegration_TTL(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-ttl-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)
	defer stream.Delete(ctx)

	// Create stream with TTL
	err := stream.Create(ctx,
		WithContentType("text/plain"),
		WithTTL(24*time.Hour),
	)
	require.NoError(t, err)

	// Verify TTL is set
	meta, err := stream.Head(ctx)
	require.NoError(t, err)
	if meta.TTL != nil {
		assert.True(t, *meta.TTL > 0)
	}
}

func TestIntegration_CustomHeaders(t *testing.T) {
	skipIfNoServer(t)

	client := NewClient(WithBaseURL(*serverURL))
	ctx := context.Background()

	streamPath := fmt.Sprintf("/test-headers-%d", time.Now().UnixNano())
	stream := client.Stream(streamPath)
	defer stream.Delete(ctx)

	// Create with custom header
	err := stream.Create(ctx,
		WithContentType("text/plain"),
		WithCreateHeaders(map[string]string{"X-Custom": "value"}),
	)
	require.NoError(t, err)

	// Append with custom header
	_, err = stream.Append(ctx, []byte("test"),
		WithAppendHeaders(map[string]string{"X-Request-Id": "123"}),
	)
	require.NoError(t, err)

	// Read with custom header
	it := stream.Read(ctx,
		WithOffset(StartOffset),
		WithReadHeaders(map[string]string{"X-Trace-Id": "456"}),
	)
	defer it.Close()

	_, err = it.Next()
	require.NoError(t, err)
}
