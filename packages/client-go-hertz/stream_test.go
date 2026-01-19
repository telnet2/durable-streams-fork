package durablestreams

import (
	"testing"

	"github.com/stretchr/testify/assert"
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
