package durablestreams

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestChunkIterator_Close(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	it := stream.Read(ctx, WithOffset(StartOffset))

	// Close should succeed
	err := it.Close()
	assert.NoError(t, err)

	// Second close should also succeed
	err = it.Close()
	assert.NoError(t, err)

	// Next after close should return error
	_, err = it.Next()
	assert.Equal(t, ErrAlreadyClosed, err)
}

func TestChunkIterator_ContextCancellation(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx, cancel := context.WithCancel(context.Background())
	it := stream.Read(ctx, WithOffset(StartOffset))
	defer it.Close()

	// Cancel context
	cancel()

	// Next should return context error
	_, err := it.Next()
	assert.Equal(t, context.Canceled, err)
}

func TestChunkIterator_PublicState(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	it := stream.Read(context.Background(),
		WithOffset(Offset("12345")),
		WithLive(LiveModeLongPoll),
		WithCursor("test-cursor"),
	)
	defer it.Close()

	// Check initial state
	assert.Equal(t, Offset("12345"), it.Offset)
	assert.False(t, it.UpToDate)
	assert.Empty(t, it.Cursor) // Cursor is set from response, not initial config
}

func TestChunkIterator_DoneOnce(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx := context.Background()
	it := stream.Read(ctx, WithOffset(StartOffset))
	defer it.Close()

	// Manually set doneOnce
	it.doneOnce = true

	// Next should return Done
	_, err := it.Next()
	assert.Equal(t, Done, err)
}

func TestChunkIterator_SSEPending(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx := context.Background()
	it := stream.Read(ctx, WithOffset(StartOffset), WithLive(LiveModeSSE))
	defer it.Close()

	// Set pending chunk
	it.ssePending = &Chunk{
		Data:       []byte("test data"),
		NextOffset: Offset("123"),
		UpToDate:   true,
	}

	// Next should return the pending chunk
	chunk, err := it.Next()
	assert.NoError(t, err)
	assert.Equal(t, []byte("test data"), chunk.Data)
	assert.Equal(t, Offset("123"), chunk.NextOffset)
	assert.True(t, chunk.UpToDate)
}

func TestChunkIterator_CloseSSEConnection(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	it := stream.Read(context.Background(), WithOffset(StartOffset), WithLive(LiveModeSSE))

	// closeSSEConnection should be safe to call even with nil resources
	it.closeSSEConnection()

	// And close should still work
	err := it.Close()
	assert.NoError(t, err)
}

func TestChunk_Fields(t *testing.T) {
	chunk := Chunk{
		NextOffset: Offset("12345"),
		Data:       []byte("test data"),
		UpToDate:   true,
		Cursor:     "cursor-value",
		ETag:       "etag-value",
		StatusCode: 200,
	}

	assert.Equal(t, Offset("12345"), chunk.NextOffset)
	assert.Equal(t, []byte("test data"), chunk.Data)
	assert.True(t, chunk.UpToDate)
	assert.Equal(t, "cursor-value", chunk.Cursor)
	assert.Equal(t, "etag-value", chunk.ETag)
	assert.Equal(t, 200, chunk.StatusCode)
}

func TestStream_ReadWithOptions(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	tests := []struct {
		name     string
		opts     []ReadOption
		wantLive LiveMode
	}{
		{
			name:     "default",
			opts:     nil,
			wantLive: LiveModeNone,
		},
		{
			name:     "long-poll",
			opts:     []ReadOption{WithLive(LiveModeLongPoll)},
			wantLive: LiveModeLongPoll,
		},
		{
			name:     "sse",
			opts:     []ReadOption{WithLive(LiveModeSSE)},
			wantLive: LiveModeSSE,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			it := stream.Read(context.Background(), tt.opts...)
			defer it.Close()

			assert.Equal(t, tt.wantLive, it.live)
		})
	}
}

func TestStream_ReadWithAutoMode(t *testing.T) {
	client := NewClient()

	tests := []struct {
		name        string
		contentType string
		wantLive    LiveMode
	}{
		{
			name:        "json uses sse",
			contentType: "application/json",
			wantLive:    LiveModeSSE,
		},
		{
			name:        "text uses sse",
			contentType: "text/plain",
			wantLive:    LiveModeSSE,
		},
		{
			name:        "binary uses long-poll",
			contentType: "application/octet-stream",
			wantLive:    LiveModeLongPoll,
		},
		{
			name:        "no content type uses long-poll",
			contentType: "",
			wantLive:    LiveModeLongPoll,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := client.Stream("http://example.com/test")
			stream.SetContentType(tt.contentType)

			it := stream.Read(context.Background(), WithLive(LiveModeAuto))
			defer it.Close()

			assert.Equal(t, tt.wantLive, it.live)
		})
	}
}

func TestStream_ReadWithTimeout(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	it := stream.Read(context.Background(),
		WithOffset(StartOffset),
		WithReadTimeout(60*time.Second),
	)
	defer it.Close()

	assert.Equal(t, 60*time.Second, it.timeout)
}
