package durablestreams

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewClient_Default(t *testing.T) {
	client := NewClient()

	require.NotNil(t, client)
	require.NotNil(t, client.hertzClient)
	assert.Equal(t, "", client.baseURL)
	assert.Equal(t, DefaultRetryPolicy(), client.retryPolicy)
}

func TestNewClient_WithBaseURL(t *testing.T) {
	client := NewClient(WithBaseURL("https://example.com"))

	assert.Equal(t, "https://example.com", client.baseURL)
}

func TestNewClient_WithBaseURL_TrimsTrailingSlash(t *testing.T) {
	client := NewClient(WithBaseURL("https://example.com/"))

	assert.Equal(t, "https://example.com", client.baseURL)
}

func TestNewClient_WithRetryPolicy(t *testing.T) {
	policy := RetryPolicy{
		MaxRetries:   5,
		InitialDelay: 200 * time.Millisecond,
		MaxDelay:     60 * time.Second,
		Multiplier:   3.0,
	}

	client := NewClient(WithRetryPolicy(policy))

	assert.Equal(t, policy, client.retryPolicy)
}

func TestClient_Stream_FullURL(t *testing.T) {
	client := NewClient()
	stream := client.Stream("https://example.com/streams/test")

	assert.Equal(t, "https://example.com/streams/test", stream.URL())
	assert.Same(t, client, stream.client)
}

func TestClient_Stream_PathWithBaseURL(t *testing.T) {
	client := NewClient(WithBaseURL("https://example.com"))
	stream := client.Stream("/streams/test")

	assert.Equal(t, "https://example.com/streams/test", stream.URL())
}

func TestClient_Stream_PathWithoutBaseURL(t *testing.T) {
	client := NewClient()
	stream := client.Stream("/streams/test")

	// Without base URL, the path is used as-is
	assert.Equal(t, "/streams/test", stream.URL())
}

func TestClient_HertzClient(t *testing.T) {
	client := NewClient()

	assert.NotNil(t, client.HertzClient())
}

func TestHeaderConstants(t *testing.T) {
	// Verify header constants match protocol spec
	assert.Equal(t, "Content-Type", headerContentType)
	assert.Equal(t, "Stream-Next-Offset", headerStreamOffset)
	assert.Equal(t, "Stream-Cursor", headerStreamCursor)
	assert.Equal(t, "Stream-Up-To-Date", headerStreamUpToDate)
	assert.Equal(t, "Stream-Seq", headerStreamSeq)
	assert.Equal(t, "Stream-TTL", headerStreamTTL)
	assert.Equal(t, "Stream-Expires-At", headerStreamExpires)
	assert.Equal(t, "ETag", headerETag)
	assert.Equal(t, "If-Match", headerIfMatch)
	assert.Equal(t, "Producer-Id", headerProducerID)
	assert.Equal(t, "Producer-Epoch", headerProducerEpoch)
	assert.Equal(t, "Producer-Seq", headerProducerSeq)
	assert.Equal(t, "Producer-Expected-Seq", headerProducerExpectedSeq)
	assert.Equal(t, "Producer-Received-Seq", headerProducerReceivedSeq)
}
