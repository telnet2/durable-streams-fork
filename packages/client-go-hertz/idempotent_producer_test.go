package durablestreams

import (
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
