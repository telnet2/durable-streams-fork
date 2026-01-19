package durablestreams

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLiveModes(t *testing.T) {
	// Ensure live modes have expected values
	assert.Equal(t, LiveMode(""), LiveModeNone)
	assert.Equal(t, LiveMode("long-poll"), LiveModeLongPoll)
	assert.Equal(t, LiveMode("sse"), LiveModeSSE)
	assert.Equal(t, LiveMode("auto"), LiveModeAuto)
}

func TestDefaultRetryPolicy(t *testing.T) {
	policy := DefaultRetryPolicy()

	assert.Equal(t, 3, policy.MaxRetries)
	assert.Equal(t, 100*time.Millisecond, policy.InitialDelay)
	assert.Equal(t, 30*time.Second, policy.MaxDelay)
	assert.Equal(t, 2.0, policy.Multiplier)
}

func TestWithContentType(t *testing.T) {
	cfg := &createConfig{}
	opt := WithContentType("application/json")
	opt(cfg)

	assert.Equal(t, "application/json", cfg.contentType)
}

func TestWithTTL(t *testing.T) {
	cfg := &createConfig{}
	opt := WithTTL(24 * time.Hour)
	opt(cfg)

	assert.Equal(t, 24*time.Hour, cfg.ttl)
}

func TestWithExpiresAt(t *testing.T) {
	now := time.Now()
	cfg := &createConfig{}
	opt := WithExpiresAt(now)
	opt(cfg)

	assert.Equal(t, now, cfg.expiresAt)
}

func TestWithInitialData(t *testing.T) {
	data := []byte("initial data")
	cfg := &createConfig{}
	opt := WithInitialData(data)
	opt(cfg)

	assert.Equal(t, data, cfg.initialData)
}

func TestWithCreateHeaders(t *testing.T) {
	headers := map[string]string{"X-Custom": "value"}
	cfg := &createConfig{}
	opt := WithCreateHeaders(headers)
	opt(cfg)

	assert.Equal(t, headers, cfg.headers)
}

func TestWithSeq(t *testing.T) {
	cfg := &appendConfig{}
	opt := WithSeq("12345")
	opt(cfg)

	assert.Equal(t, "12345", cfg.seq)
}

func TestWithIfMatch(t *testing.T) {
	cfg := &appendConfig{}
	opt := WithIfMatch("etag-value")
	opt(cfg)

	assert.Equal(t, "etag-value", cfg.ifMatch)
}

func TestWithAppendHeaders(t *testing.T) {
	headers := map[string]string{"X-Custom": "value"}
	cfg := &appendConfig{}
	opt := WithAppendHeaders(headers)
	opt(cfg)

	assert.Equal(t, headers, cfg.headers)
}

func TestWithOffset(t *testing.T) {
	cfg := &readConfig{}
	opt := WithOffset(Offset("12345"))
	opt(cfg)

	assert.Equal(t, Offset("12345"), cfg.offset)
}

func TestWithLive(t *testing.T) {
	cfg := &readConfig{}
	opt := WithLive(LiveModeLongPoll)
	opt(cfg)

	assert.Equal(t, LiveModeLongPoll, cfg.live)
}

func TestWithCursor(t *testing.T) {
	cfg := &readConfig{}
	opt := WithCursor("cursor-value")
	opt(cfg)

	assert.Equal(t, "cursor-value", cfg.cursor)
}

func TestWithReadHeaders(t *testing.T) {
	headers := map[string]string{"X-Custom": "value"}
	cfg := &readConfig{}
	opt := WithReadHeaders(headers)
	opt(cfg)

	assert.Equal(t, headers, cfg.headers)
}

func TestWithReadTimeout(t *testing.T) {
	cfg := &readConfig{}
	opt := WithReadTimeout(60 * time.Second)
	opt(cfg)

	assert.Equal(t, 60*time.Second, cfg.timeout)
}

func TestWithHeadHeaders(t *testing.T) {
	headers := map[string]string{"X-Custom": "value"}
	cfg := &headConfig{}
	opt := WithHeadHeaders(headers)
	opt(cfg)

	assert.Equal(t, headers, cfg.headers)
}

func TestWithDeleteHeaders(t *testing.T) {
	headers := map[string]string{"X-Custom": "value"}
	cfg := &deleteConfig{}
	opt := WithDeleteHeaders(headers)
	opt(cfg)

	assert.Equal(t, headers, cfg.headers)
}
