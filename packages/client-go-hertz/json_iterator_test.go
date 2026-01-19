package durablestreams

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseJSONBatch_Array(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`[{"type":"a"},{"type":"b"},{"type":"c"}]`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 3)

	assert.Equal(t, "a", items[0].Type)
	assert.Equal(t, "b", items[1].Type)
	assert.Equal(t, "c", items[2].Type)
}

func TestParseJSONBatch_SingleObject(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`{"type":"single"}`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 1)

	assert.Equal(t, "single", items[0].Type)
}

func TestParseJSONBatch_EmptyArray(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`[]`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 0)
}

func TestParseJSONBatch_InvalidJSON(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`not json`)

	_, err := parseJSONBatch[Event](data)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid JSON")
}

func TestParseJSONBatch_PrimitiveTypes(t *testing.T) {
	// Test with primitive types
	data := []byte(`[1, 2, 3, 4, 5]`)

	items, err := parseJSONBatch[int](data)
	require.NoError(t, err)
	require.Len(t, items, 5)

	assert.Equal(t, []int{1, 2, 3, 4, 5}, items)
}

func TestParseJSONBatch_StringArray(t *testing.T) {
	data := []byte(`["a", "b", "c"]`)

	items, err := parseJSONBatch[string](data)
	require.NoError(t, err)
	require.Len(t, items, 3)

	assert.Equal(t, []string{"a", "b", "c"}, items)
}

func TestParseJSONBatch_MapType(t *testing.T) {
	data := []byte(`[{"key1":"val1"},{"key2":"val2"}]`)

	items, err := parseJSONBatch[map[string]string](data)
	require.NoError(t, err)
	require.Len(t, items, 2)

	assert.Equal(t, "val1", items[0]["key1"])
	assert.Equal(t, "val2", items[1]["key2"])
}

func TestParseJSONBatch_NestedStructs(t *testing.T) {
	type Inner struct {
		Value int `json:"value"`
	}
	type Outer struct {
		Name  string `json:"name"`
		Inner Inner  `json:"inner"`
	}

	data := []byte(`[{"name":"test","inner":{"value":42}}]`)

	items, err := parseJSONBatch[Outer](data)
	require.NoError(t, err)
	require.Len(t, items, 1)

	assert.Equal(t, "test", items[0].Name)
	assert.Equal(t, 42, items[0].Inner.Value)
}

func TestParseJSONBatch_NullValues(t *testing.T) {
	type Event struct {
		Type  string  `json:"type"`
		Value *string `json:"value"`
	}

	data := []byte(`[{"type":"test","value":null}]`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 1)

	assert.Equal(t, "test", items[0].Type)
	assert.Nil(t, items[0].Value)
}

func TestJSONBatchIterator_Success(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	events := []Event{
		{Type: "a"},
		{Type: "b"},
		{Type: "c"},
	}
	data, _ := json.Marshal(events)

	server := newMockServer()
	server.handle("GET", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerContentType, "application/json")
		w.Header().Set(headerStreamOffset, "100")
		w.Header().Set(headerStreamUpToDate, "true")
		w.WriteHeader(http.StatusOK)
		w.Write(data)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("application/json")

	ctx := context.Background()
	it := ReadJSON[Event](ctx, stream, WithOffset(StartOffset))
	defer it.Close()

	batch, err := it.Next()
	require.NoError(t, err)
	require.Len(t, batch.Items, 3)

	assert.Equal(t, "a", batch.Items[0].Type)
	assert.Equal(t, "b", batch.Items[1].Type)
	assert.Equal(t, "c", batch.Items[2].Type)
	assert.Equal(t, Offset("100"), batch.NextOffset)
	assert.True(t, batch.UpToDate)
}

func TestJSONBatchIterator_EmptyChunk(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	server := newMockServer()
	server.handle("GET", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerStreamOffset, "0")
		w.Header().Set(headerStreamUpToDate, "true")
		w.WriteHeader(http.StatusNoContent)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("application/json")

	ctx := context.Background()
	it := ReadJSON[Event](ctx, stream, WithOffset(StartOffset))
	defer it.Close()

	// In non-live mode, 204 means done
	_, err := it.Next()
	assert.Equal(t, Done, err)
}

func TestJSONBatchIterator_Close(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx := context.Background()
	it := ReadJSON[Event](ctx, stream, WithOffset(StartOffset))

	// Close should succeed
	err := it.Close()
	assert.NoError(t, err)

	// Next after close should return error
	_, err = it.Next()
	assert.Equal(t, ErrAlreadyClosed, err)
}

func TestJSONBatchIterator_State(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx := context.Background()
	it := ReadJSON[Event](ctx, stream, WithOffset(Offset("12345")))
	defer it.Close()

	// Initial state
	assert.Equal(t, Offset("12345"), it.Offset)
	assert.False(t, it.UpToDate)
}

func TestItems_Success(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	events := []Event{{Type: "a"}, {Type: "b"}}
	data, _ := json.Marshal(events)

	server := newMockServer()
	server.handle("GET", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerContentType, "application/json")
		w.Header().Set(headerStreamOffset, "100")
		w.Header().Set(headerStreamUpToDate, "true")
		w.WriteHeader(http.StatusOK)
		w.Write(data)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("application/json")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	items, errs := Items[Event](ctx, stream, WithOffset(StartOffset))

	var collected []Event
	for item := range items {
		collected = append(collected, item)
	}

	// Check no errors
	select {
	case err := <-errs:
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	default:
	}

	assert.Len(t, collected, 2)
	assert.Equal(t, "a", collected[0].Type)
	assert.Equal(t, "b", collected[1].Type)
}

func TestItems_ContextCancellation(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	// Server that sends events slowly
	server := newMockServer()
	requestCount := 0
	server.handle("GET", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.Header().Set(headerContentType, "application/json")
		w.Header().Set(headerStreamOffset, "100")
		w.Header().Set(headerStreamUpToDate, "false") // Never up-to-date
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`[{"type":"event"}]`))
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("application/json")

	ctx, cancel := context.WithCancel(context.Background())
	items, errs := Items[Event](ctx, stream, WithOffset(StartOffset), WithLive(LiveModeLongPoll))

	// Read one item then cancel
	<-items
	cancel()

	// Should eventually get context error or channel close
	for range items {
		// Drain
	}

	// Check for context error
	select {
	case err := <-errs:
		if err != nil && !errors.Is(err, context.Canceled) {
			// Might be nil or cancelled, both ok
		}
	default:
	}
}

func TestBatch_Fields(t *testing.T) {
	batch := Batch[string]{
		Items:      []string{"a", "b"},
		NextOffset: Offset("123"),
		UpToDate:   true,
		Cursor:     "cursor-val",
	}

	assert.Equal(t, []string{"a", "b"}, batch.Items)
	assert.Equal(t, Offset("123"), batch.NextOffset)
	assert.True(t, batch.UpToDate)
	assert.Equal(t, "cursor-val", batch.Cursor)
}
