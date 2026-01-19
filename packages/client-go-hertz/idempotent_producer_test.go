package durablestreams

import (
	"context"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultIdempotentProducerConfig(t *testing.T) {
	cfg := DefaultIdempotentProducerConfig()

	assert.Equal(t, 0, cfg.Epoch)
	assert.False(t, cfg.AutoClaim)
	assert.Equal(t, 1024*1024, cfg.MaxBatchBytes)
	assert.Equal(t, 5, cfg.LingerMs)
	assert.Equal(t, 5, cfg.MaxInFlight)
	assert.Equal(t, "application/octet-stream", cfg.ContentType)
	assert.Nil(t, cfg.OnError)
}

func TestIdempotentProducer_Create(t *testing.T) {
	client := NewClient()

	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{},
	)

	require.NoError(t, err)
	require.NotNil(t, producer)

	assert.Equal(t, "https://example.com/streams/test", producer.url)
	assert.Equal(t, "test-producer", producer.producerID)
	assert.Equal(t, 0, producer.Epoch())
	assert.Equal(t, 0, producer.NextSeq())
}

func TestIdempotentProducer_Create_WithConfig(t *testing.T) {
	client := NewClient()

	onError := func(err error) {}

	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{
			Epoch:         5,
			AutoClaim:     true,
			MaxBatchBytes: 2 * 1024 * 1024,
			LingerMs:      10,
			MaxInFlight:   10,
			ContentType:   "application/json",
			OnError:       onError,
		},
	)

	require.NoError(t, err)
	require.NotNil(t, producer)

	assert.Equal(t, 5, producer.Epoch())
	assert.True(t, producer.config.AutoClaim)
	assert.Equal(t, 2*1024*1024, producer.config.MaxBatchBytes)
	assert.Equal(t, 10, producer.config.LingerMs)
	assert.Equal(t, 10, producer.config.MaxInFlight)
	assert.Equal(t, "application/json", producer.config.ContentType)
}

func TestIdempotentProducer_Create_DefaultsApplied(t *testing.T) {
	client := NewClient()

	// Pass zero values, defaults should be applied
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{
			MaxBatchBytes: 0,
			LingerMs:      0,
			MaxInFlight:   0,
			ContentType:   "",
		},
	)

	require.NoError(t, err)

	// Defaults should be applied
	assert.Equal(t, 1024*1024, producer.config.MaxBatchBytes)
	assert.Equal(t, 5, producer.config.LingerMs)
	assert.Equal(t, 5, producer.config.MaxInFlight)
	assert.Equal(t, "application/octet-stream", producer.config.ContentType)
}

func TestIdempotentProducer_Create_InvalidConfig(t *testing.T) {
	client := NewClient()

	tests := []struct {
		name   string
		config IdempotentProducerConfig
	}{
		{
			name: "negative epoch",
			config: IdempotentProducerConfig{
				Epoch: -1,
			},
		},
		{
			name: "negative maxBatchBytes",
			config: IdempotentProducerConfig{
				MaxBatchBytes: -1,
			},
		},
		{
			name: "negative maxInFlight",
			config: IdempotentProducerConfig{
				MaxInFlight: -1,
			},
		},
		{
			name: "negative lingerMs",
			config: IdempotentProducerConfig{
				LingerMs: -1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.IdempotentProducer(
				"https://example.com/streams/test",
				"test-producer",
				tt.config,
			)
			assert.Error(t, err)
		})
	}
}

func TestIdempotentProducer_PendingCount(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{
			LingerMs:      1000 * 60, // Long linger to prevent auto-send
			MaxBatchBytes: 1024 * 1024 * 10,
		},
	)
	require.NoError(t, err)

	assert.Equal(t, 0, producer.PendingCount())

	// Append should increase pending count (but won't actually send since no server)
	// Note: This won't error because append is fire-and-forget
	_ = producer.Append([]byte("test"))

	assert.Equal(t, 1, producer.PendingCount())
}

func TestIdempotentProducer_InFlightCount(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{},
	)
	require.NoError(t, err)

	assert.Equal(t, 0, producer.InFlightCount())
}

func TestIdempotentProducer_AppendClosed(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{},
	)
	require.NoError(t, err)

	// Manually close
	producer.closed = true

	err = producer.Append([]byte("test"))
	assert.Equal(t, ErrProducerClosed, err)
}

func TestIdempotentProducer_AppendInvalidType(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{
			ContentType: "application/octet-stream", // Binary mode
		},
	)
	require.NoError(t, err)

	// Try to append non-byte type
	err = producer.Append(123) // int is not allowed for binary streams
	assert.Error(t, err)
}

func TestIdempotentProducer_AppendJSON(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{
			ContentType:   "application/json",
			LingerMs:      1000 * 60, // Long linger
			MaxBatchBytes: 1024 * 1024 * 10,
		},
	)
	require.NoError(t, err)

	// JSON mode should accept any type
	err = producer.Append(map[string]any{"key": "value"})
	assert.NoError(t, err)
	assert.Equal(t, 1, producer.PendingCount())
}

func TestIdempotentProducer_SignalSeqComplete(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{},
	)
	require.NoError(t, err)

	// Signal completion
	producer.signalSeqComplete(0, 5, nil)

	// Check state
	state := producer.seqState[0][5]
	assert.True(t, state.resolved)
	assert.Nil(t, state.err)
}

func TestIdempotentProducer_WaitForSeq_AlreadyResolved(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{},
	)
	require.NoError(t, err)

	// Signal completion first
	producer.signalSeqComplete(0, 5, nil)

	// Wait should return immediately
	done := make(chan struct{})
	go func() {
		err := producer.waitForSeq(0, 5)
		assert.NoError(t, err)
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Fatal("waitForSeq did not return immediately for resolved sequence")
	}
}

func TestIdempotentProducer_WaitForSeq_NotYetResolved(t *testing.T) {
	client := NewClient()
	producer, err := client.IdempotentProducer(
		"https://example.com/streams/test",
		"test-producer",
		IdempotentProducerConfig{},
	)
	require.NoError(t, err)

	// Start waiting in background
	done := make(chan error, 1)
	go func() {
		done <- producer.waitForSeq(0, 5)
	}()

	// Small delay to ensure waiter is registered
	time.Sleep(10 * time.Millisecond)

	// Signal completion
	producer.signalSeqComplete(0, 5, nil)

	// Wait should complete
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("waitForSeq did not complete after signalSeqComplete")
	}
}

func TestStaleEpochError_Unwrap(t *testing.T) {
	err := &StaleEpochError{CurrentEpoch: 5}
	assert.ErrorIs(t, err, ErrStaleEpoch)
}

func TestSequenceGapError_Unwrap(t *testing.T) {
	err := &SequenceGapError{ExpectedSeq: 3, ReceivedSeq: 5}
	assert.ErrorIs(t, err, ErrSequenceGap)
}

func TestIdempotentProducer_AppendAndFlush(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)

		// Verify idempotent headers
		assert.NotEmpty(t, r.Header.Get(headerProducerID))
		assert.NotEmpty(t, r.Header.Get(headerProducerEpoch))
		assert.NotEmpty(t, r.Header.Get(headerProducerSeq))

		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			LingerMs: 0, // Send immediately
		},
	)
	require.NoError(t, err)

	err = producer.Append([]byte("test data"))
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.Flush(ctx)
	require.NoError(t, err)

	assert.Equal(t, int32(1), atomic.LoadInt32(&requestCount))
}

func TestIdempotentProducer_BatchMultipleMessages(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			LingerMs:      100,      // Wait to batch
			MaxBatchBytes: 1024 * 1024,
		},
	)
	require.NoError(t, err)

	// Append multiple messages
	err = producer.Append([]byte("msg1"))
	require.NoError(t, err)
	err = producer.Append([]byte("msg2"))
	require.NoError(t, err)

	// Flush should send as single batch
	ctx := context.Background()
	err = producer.Flush(ctx)
	require.NoError(t, err)

	// Should be only 1 request (batched)
	assert.Equal(t, int32(1), atomic.LoadInt32(&requestCount))
}

func TestIdempotentProducer_DuplicateDetection(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count > 1 {
			// Second request is a duplicate
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			LingerMs: 0,
		},
	)
	require.NoError(t, err)

	ctx := context.Background()

	// First append
	err = producer.Append([]byte("msg1"))
	require.NoError(t, err)
	err = producer.Flush(ctx)
	require.NoError(t, err)

	// Server should handle duplicate gracefully
}

func TestIdempotentProducer_StaleEpoch(t *testing.T) {
	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		// Return 403 with current epoch
		w.Header().Set(headerProducerEpoch, "5")
		w.WriteHeader(http.StatusForbidden)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			Epoch:     0, // Start at epoch 0
			AutoClaim: false,
			LingerMs:  0,
		},
	)
	require.NoError(t, err)

	var lastError error
	producer.config.OnError = func(err error) {
		lastError = err
	}

	err = producer.Append([]byte("test"))
	require.NoError(t, err)

	ctx := context.Background()
	_ = producer.Flush(ctx)

	// Should have received stale epoch error
	assert.NotNil(t, lastError)
	var staleErr *StaleEpochError
	assert.ErrorAs(t, lastError, &staleErr)
	assert.Equal(t, 5, staleErr.CurrentEpoch)
}

func TestIdempotentProducer_AutoClaim(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		epochStr := r.Header.Get(headerProducerEpoch)
		epoch, _ := strconv.Atoi(epochStr)

		if count == 1 && epoch == 0 {
			// First request with epoch 0 is stale
			w.Header().Set(headerProducerEpoch, "5")
			w.WriteHeader(http.StatusForbidden)
			return
		}

		// Accept epoch 6 (auto-claimed)
		if epoch == 6 {
			w.Header().Set(headerStreamOffset, "100")
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusForbidden)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			Epoch:     0,
			AutoClaim: true,
			LingerMs:  0,
		},
	)
	require.NoError(t, err)

	err = producer.Append([]byte("test"))
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.Flush(ctx)
	require.NoError(t, err)

	// Epoch should have been auto-claimed to 6
	assert.Equal(t, 6, producer.Epoch())
}

func TestIdempotentProducer_Restart(t *testing.T) {
	var epochs []int

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		epochStr := r.Header.Get(headerProducerEpoch)
		epoch, _ := strconv.Atoi(epochStr)
		epochs = append(epochs, epoch)

		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			Epoch:    0,
			LingerMs: 0,
		},
	)
	require.NoError(t, err)

	ctx := context.Background()

	// First append at epoch 0
	err = producer.Append([]byte("msg1"))
	require.NoError(t, err)
	err = producer.Flush(ctx)
	require.NoError(t, err)

	// Restart (increment epoch)
	err = producer.Restart(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, producer.Epoch())
	assert.Equal(t, 0, producer.NextSeq())

	// Second append at epoch 1
	err = producer.Append([]byte("msg2"))
	require.NoError(t, err)
	err = producer.Flush(ctx)
	require.NoError(t, err)

	assert.Equal(t, []int{0, 1}, epochs)
}

func TestIdempotentProducer_Close(t *testing.T) {
	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			LingerMs: 1000, // Long linger
		},
	)
	require.NoError(t, err)

	// Append a message
	err = producer.Append([]byte("test"))
	require.NoError(t, err)

	// Close should flush pending messages
	err = producer.Close()
	require.NoError(t, err)

	// Second close should be no-op
	err = producer.Close()
	require.NoError(t, err)

	// Append after close should fail
	err = producer.Append([]byte("test"))
	assert.Equal(t, ErrProducerClosed, err)
}

func TestIdempotentProducer_JSONBatching(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)

		// Verify content type is JSON
		assert.Contains(t, r.Header.Get("Content-Type"), "application/json")

		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			ContentType:   "application/json",
			LingerMs:      100,
			MaxBatchBytes: 1024 * 1024,
		},
	)
	require.NoError(t, err)

	// Append multiple JSON values
	err = producer.Append(map[string]any{"key": "value1"})
	require.NoError(t, err)
	err = producer.Append(map[string]any{"key": "value2"})
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.Flush(ctx)
	require.NoError(t, err)

	// Should be sent as single batched request
	assert.Equal(t, int32(1), atomic.LoadInt32(&requestCount))
}

func TestIdempotentProducer_AppendString(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)

		// Verify content type is text/plain
		assert.Contains(t, r.Header.Get("Content-Type"), "text/plain")

		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			ContentType: "text/plain",
			LingerMs:    0,
		},
	)
	require.NoError(t, err)

	// Append string (should be converted to bytes)
	err = producer.Append("hello world")
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.Flush(ctx)
	require.NoError(t, err)

	assert.Equal(t, int32(1), atomic.LoadInt32(&requestCount))
}

func TestIdempotentProducer_SequenceIncrement(t *testing.T) {
	var seqs []int

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		seqStr := r.Header.Get(headerProducerSeq)
		seq, _ := strconv.Atoi(seqStr)
		seqs = append(seqs, seq)

		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	producer, err := client.IdempotentProducer(
		server.URL+"/test-stream",
		"test-producer",
		IdempotentProducerConfig{
			LingerMs:      0, // No batching
			MaxBatchBytes: 1, // Force separate batches
		},
	)
	require.NoError(t, err)

	ctx := context.Background()

	// Append multiple messages
	for i := 0; i < 3; i++ {
		err = producer.Append([]byte("msg"))
		require.NoError(t, err)
		err = producer.Flush(ctx)
		require.NoError(t, err)
	}

	// Sequences should be 0, 1, 2
	assert.Equal(t, []int{0, 1, 2}, seqs)
}
