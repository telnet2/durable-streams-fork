package durablestreams

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStream_URL(t *testing.T) {
	client := NewClient()
	stream := client.Stream("https://example.com/streams/test")

	assert.Equal(t, "https://example.com/streams/test", stream.URL())
}

func TestStream_ContentType(t *testing.T) {
	client := NewClient()
	stream := client.Stream("https://example.com/streams/test")

	// Initially empty
	assert.Empty(t, stream.ContentType())

	// After setting
	stream.SetContentType("application/json")
	assert.Equal(t, "application/json", stream.ContentType())
}

func TestStream_BuildReadURL(t *testing.T) {
	client := NewClient()
	stream := client.Stream("https://example.com/streams/test")

	tests := []struct {
		name     string
		offset   Offset
		live     LiveMode
		cursor   string
		wantPath string
	}{
		{
			name:     "start offset",
			offset:   StartOffset,
			live:     LiveModeNone,
			cursor:   "",
			wantPath: "https://example.com/streams/test?offset=-1",
		},
		{
			name:     "with offset",
			offset:   Offset("12345"),
			live:     LiveModeNone,
			cursor:   "",
			wantPath: "https://example.com/streams/test?offset=12345",
		},
		{
			name:     "long-poll mode",
			offset:   Offset("12345"),
			live:     LiveModeLongPoll,
			cursor:   "",
			wantPath: "https://example.com/streams/test?live=long-poll&offset=12345",
		},
		{
			name:     "sse mode",
			offset:   Offset("12345"),
			live:     LiveModeSSE,
			cursor:   "",
			wantPath: "https://example.com/streams/test?live=sse&offset=12345",
		},
		{
			name:     "with cursor",
			offset:   Offset("12345"),
			live:     LiveModeLongPoll,
			cursor:   "cursor-value",
			wantPath: "https://example.com/streams/test?cursor=cursor-value&live=long-poll&offset=12345",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := stream.buildReadURL(tt.offset, tt.live, tt.cursor)
			assert.Equal(t, tt.wantPath, url)
		})
	}
}

func TestStream_SelectLiveMode(t *testing.T) {
	client := NewClient()

	tests := []struct {
		name        string
		contentType string
		want        LiveMode
	}{
		{"no content type", "", LiveModeLongPoll},
		{"text/plain", "text/plain", LiveModeSSE},
		{"text/html", "text/html", LiveModeSSE},
		{"application/json", "application/json", LiveModeSSE},
		{"application/octet-stream", "application/octet-stream", LiveModeLongPoll},
		{"image/png", "image/png", LiveModeLongPoll},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := client.Stream("https://example.com/streams/test")
			stream.SetContentType(tt.contentType)

			assert.Equal(t, tt.want, stream.selectLiveMode())
		})
	}
}

func TestNormalizeContentType(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"", ""},
		{"application/json", "application/json"},
		{"APPLICATION/JSON", "application/json"},
		{"application/json; charset=utf-8", "application/json"},
		{"text/plain; charset=utf-8", "text/plain"},
		{"  text/html  ; charset=utf-8", "text/html"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			assert.Equal(t, tt.want, normalizeContentType(tt.input))
		})
	}
}

func TestStream_Create_Success(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "application/json")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	err := stream.Create(ctx, WithContentType("application/json"))

	require.NoError(t, err)
	assert.Equal(t, "application/json", stream.ContentType())

	// Verify request
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "PUT", reqs[0].Method)
}

func TestStream_Create_WithTTL(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	err := stream.Create(ctx,
		WithContentType("text/plain"),
		WithTTL(24*time.Hour),
	)

	require.NoError(t, err)

	// Verify TTL header
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "86400", reqs[0].Headers.Get(headerStreamTTL))
}

func TestStream_Create_WithExpiresAt(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	expiry := time.Now().Add(24 * time.Hour)
	ctx := context.Background()
	err := stream.Create(ctx,
		WithContentType("text/plain"),
		WithExpiresAt(expiry),
	)

	require.NoError(t, err)

	// Verify expiry header
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.NotEmpty(t, reqs[0].Headers.Get(headerStreamExpires))
}

func TestStream_Create_WithInitialData(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	err := stream.Create(ctx,
		WithContentType("text/plain"),
		WithInitialData([]byte("initial data")),
	)

	require.NoError(t, err)

	// Verify body
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, []byte("initial data"), reqs[0].Body)
}

func TestStream_Create_Conflict(t *testing.T) {
	server := newMockServer()
	server.handle("PUT", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	err := stream.Create(ctx)

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrStreamExists))
}

func TestStream_Head_Success(t *testing.T) {
	server, handler := setupMockStream(t, "/test-stream", "application/json")
	handler.offset = 12345

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	meta, err := stream.Head(ctx)

	require.NoError(t, err)
	assert.Equal(t, "application/json", meta.ContentType)
	assert.Equal(t, Offset("12345"), meta.NextOffset)
	assert.Equal(t, "application/json", stream.ContentType()) // Should be cached
}

func TestStream_Head_NotFound(t *testing.T) {
	server := newMockServer()
	server.handle("HEAD", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	_, err := stream.Head(ctx)

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrStreamNotFound))
}

func TestStream_Append_Success(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("text/plain")

	ctx := context.Background()
	result, err := stream.Append(ctx, []byte("test data"))

	require.NoError(t, err)
	assert.NotEmpty(t, result.NextOffset)

	// Verify request
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "POST", reqs[0].Method)
	assert.Equal(t, []byte("test data"), reqs[0].Body)
}

func TestStream_Append_WithSeq(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("text/plain")

	ctx := context.Background()
	_, err := stream.Append(ctx, []byte("test"), WithSeq("42"))

	require.NoError(t, err)

	// Verify seq header
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "42", reqs[0].Headers.Get(headerStreamSeq))
}

func TestStream_Append_WithIfMatch(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("text/plain")

	ctx := context.Background()
	_, err := stream.Append(ctx, []byte("test"), WithIfMatch("etag-123"))

	require.NoError(t, err)

	// Verify if-match header
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "etag-123", reqs[0].Headers.Get(headerIfMatch))
}

func TestStream_Append_Empty(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx := context.Background()
	_, err := stream.Append(ctx, []byte{})

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrEmptyAppend))
}

func TestStream_Append_NotFound(t *testing.T) {
	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	_, err := stream.Append(ctx, []byte("test"))

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrStreamNotFound))
}

func TestStream_AppendJSON_Success(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "application/json")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")
	stream.SetContentType("application/json")

	ctx := context.Background()
	result, err := stream.AppendJSON(ctx, map[string]any{"key": "value"})

	require.NoError(t, err)
	assert.NotEmpty(t, result.NextOffset)

	// Verify JSON body
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assertJSONEqual(t, `{"key":"value"}`, string(reqs[0].Body))
}

func TestStream_AppendJSON_MarshalError(t *testing.T) {
	client := NewClient()
	stream := client.Stream("http://example.com/test")

	ctx := context.Background()
	// channels cannot be marshaled to JSON
	_, err := stream.AppendJSON(ctx, make(chan int))

	require.Error(t, err)
}

func TestStream_Delete_Success(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	err := stream.Delete(ctx)

	require.NoError(t, err)

	// Verify request
	reqs := server.getRequests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "DELETE", reqs[0].Method)
}

func TestStream_Delete_NotFound(t *testing.T) {
	server := newMockServer()
	server.handle("DELETE", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	err := stream.Delete(ctx)

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrStreamNotFound))
}

func TestStream_Read_CatchUp(t *testing.T) {
	server, handler := setupMockStream(t, "/test-stream", "text/plain")
	handler.data = []byte("hello world")
	handler.offset = 11

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	it := stream.Read(ctx, WithOffset(StartOffset))
	defer it.Close()

	chunk, err := it.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("hello world"), chunk.Data)
	assert.True(t, chunk.UpToDate)
	assert.Equal(t, Offset("11"), chunk.NextOffset)
}

func TestStream_Read_NoContent(t *testing.T) {
	server := newMockServer()
	server.handle("GET", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerStreamOffset, "0")
		w.Header().Set(headerStreamUpToDate, "true")
		w.WriteHeader(http.StatusNoContent)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	it := stream.Read(ctx, WithOffset(StartOffset))
	defer it.Close()

	// In non-live mode, 204 means done
	_, err := it.Next()
	assert.Equal(t, Done, err)
}

func TestStream_Read_Gone(t *testing.T) {
	server := newMockServer()
	server.handle("GET", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusGone)
	})
	t.Cleanup(server.Close)

	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	it := stream.Read(ctx, WithOffset(StartOffset))
	defer it.Close()

	_, err := it.Next()
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrOffsetGone))
}

func TestStream_CustomHeaders(t *testing.T) {
	server, _ := setupMockStream(t, "/test-stream", "text/plain")
	client := NewClient(WithBaseURL(server.URL))
	stream := client.Stream("/test-stream")

	ctx := context.Background()

	// Test create with custom headers
	err := stream.Create(ctx,
		WithContentType("text/plain"),
		WithCreateHeaders(map[string]string{"X-Custom": "create"}),
	)
	require.NoError(t, err)

	// Verify header
	reqs := server.getRequests()
	assert.Equal(t, "create", reqs[0].Headers.Get("X-Custom"))

	server.clearRequests()

	// Test append with custom headers
	_, err = stream.Append(ctx, []byte("test"),
		WithAppendHeaders(map[string]string{"X-Custom": "append"}),
	)
	require.NoError(t, err)

	reqs = server.getRequests()
	assert.Equal(t, "append", reqs[0].Headers.Get("X-Custom"))
}
