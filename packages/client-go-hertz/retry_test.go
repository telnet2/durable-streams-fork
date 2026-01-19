package durablestreams

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsRetryableStatus(t *testing.T) {
	tests := []struct {
		status int
		want   bool
	}{
		{200, false},
		{201, false},
		{204, false},
		{400, false},
		{401, false},
		{403, false},
		{404, false},
		{409, false},
		{429, true},  // Too Many Requests
		{500, true},  // Internal Server Error
		{502, true},  // Bad Gateway
		{503, true},  // Service Unavailable
		{504, true},  // Gateway Timeout
	}

	for _, tt := range tests {
		t.Run(string(rune(tt.status)), func(t *testing.T) {
			assert.Equal(t, tt.want, isRetryableStatus(tt.status))
		})
	}
}

func TestCalculateBackoff(t *testing.T) {
	policy := RetryPolicy{
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     10 * time.Second,
		Multiplier:   2.0,
	}

	// Test that backoff increases
	delay0 := calculateBackoff(0, policy)
	delay1 := calculateBackoff(1, policy)
	delay2 := calculateBackoff(2, policy)

	// Due to jitter, we can't assert exact values, but the trend should be increasing
	// Base values: 100ms, 200ms, 400ms
	// With ±25% jitter: 75-125ms, 150-250ms, 300-500ms
	assert.True(t, delay0 >= 75*time.Millisecond && delay0 <= 125*time.Millisecond)
	assert.True(t, delay1 >= 150*time.Millisecond && delay1 <= 250*time.Millisecond)
	assert.True(t, delay2 >= 300*time.Millisecond && delay2 <= 500*time.Millisecond)
}

func TestCalculateBackoff_MaxDelay(t *testing.T) {
	policy := RetryPolicy{
		InitialDelay: 1 * time.Second,
		MaxDelay:     2 * time.Second,
		Multiplier:   10.0,
	}

	// After a few attempts, should hit max delay
	delay := calculateBackoff(5, policy)

	// With ±25% jitter on max delay of 2s: 1.5s - 2.5s
	assert.True(t, delay >= 1500*time.Millisecond && delay <= 2500*time.Millisecond)
}

func TestShouldRetry(t *testing.T) {
	policy := RetryPolicy{
		MaxRetries: 3,
	}

	tests := []struct {
		name       string
		statusCode int
		attempt    int
		want       bool
	}{
		{"first attempt 500", 500, 0, true},
		{"second attempt 503", 503, 1, true},
		{"max attempts reached", 500, 3, false},
		{"non-retryable 404", 404, 0, false},
		{"non-retryable 400", 400, 0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, shouldRetry(tt.statusCode, tt.attempt, policy))
		})
	}
}

func TestSleepWithContext(t *testing.T) {
	t.Run("completes normally", func(t *testing.T) {
		ctx := context.Background()
		start := time.Now()

		err := sleepWithContext(ctx, 50*time.Millisecond)

		elapsed := time.Since(start)
		assert.NoError(t, err)
		assert.True(t, elapsed >= 50*time.Millisecond)
	})

	t.Run("cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		err := sleepWithContext(ctx, 1*time.Hour) // Long sleep

		assert.Equal(t, context.Canceled, err)
	})

	t.Run("timeout context", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		start := time.Now()
		err := sleepWithContext(ctx, 1*time.Hour) // Long sleep
		elapsed := time.Since(start)

		assert.Equal(t, context.DeadlineExceeded, err)
		assert.True(t, elapsed < 100*time.Millisecond) // Should exit quickly
	})
}

func TestClient_RetryOnServerError(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count < 3 {
			// First two requests fail with 503
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		// Third request succeeds
		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(
		WithBaseURL(server.URL),
		WithRetryPolicy(RetryPolicy{
			MaxRetries:   5,
			InitialDelay: 1 * time.Millisecond,
			MaxDelay:     10 * time.Millisecond,
			Multiplier:   2.0,
		}),
	)
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	result, err := stream.Append(ctx, []byte("test"))

	require.NoError(t, err)
	assert.NotEmpty(t, result.NextOffset)
	assert.Equal(t, int32(3), atomic.LoadInt32(&requestCount))
}

func TestClient_RetryOn429(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count < 2 {
			// First request fails with 429
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		// Second request succeeds
		w.Header().Set(headerStreamOffset, "100")
		w.WriteHeader(http.StatusOK)
	})
	t.Cleanup(server.Close)

	client := NewClient(
		WithBaseURL(server.URL),
		WithRetryPolicy(RetryPolicy{
			MaxRetries:   3,
			InitialDelay: 1 * time.Millisecond,
			MaxDelay:     10 * time.Millisecond,
			Multiplier:   2.0,
		}),
	)
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	result, err := stream.Append(ctx, []byte("test"))

	require.NoError(t, err)
	assert.NotEmpty(t, result.NextOffset)
	assert.Equal(t, int32(2), atomic.LoadInt32(&requestCount))
}

func TestClient_NoRetryOn4xx(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		w.WriteHeader(http.StatusNotFound)
	})
	t.Cleanup(server.Close)

	client := NewClient(
		WithBaseURL(server.URL),
		WithRetryPolicy(RetryPolicy{
			MaxRetries:   5,
			InitialDelay: 1 * time.Millisecond,
			MaxDelay:     10 * time.Millisecond,
			Multiplier:   2.0,
		}),
	)
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	_, err := stream.Append(ctx, []byte("test"))

	require.Error(t, err)
	// Should not retry 404
	assert.Equal(t, int32(1), atomic.LoadInt32(&requestCount))
}

func TestClient_MaxRetriesExceeded(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	t.Cleanup(server.Close)

	client := NewClient(
		WithBaseURL(server.URL),
		WithRetryPolicy(RetryPolicy{
			MaxRetries:   2,
			InitialDelay: 1 * time.Millisecond,
			MaxDelay:     10 * time.Millisecond,
			Multiplier:   2.0,
		}),
	)
	stream := client.Stream("/test-stream")

	ctx := context.Background()
	_, err := stream.Append(ctx, []byte("test"))

	require.Error(t, err)
	// 1 initial + 2 retries = 3 total
	assert.Equal(t, int32(3), atomic.LoadInt32(&requestCount))
}

func TestClient_RetryWithContextTimeout(t *testing.T) {
	var requestCount int32

	server := newMockServer()
	server.handle("POST", "/test-stream", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		// Slow response to trigger timeout
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	t.Cleanup(server.Close)

	client := NewClient(
		WithBaseURL(server.URL),
		WithRetryPolicy(RetryPolicy{
			MaxRetries:   5,
			InitialDelay: 50 * time.Millisecond,
			MaxDelay:     100 * time.Millisecond,
			Multiplier:   2.0,
		}),
	)
	stream := client.Stream("/test-stream")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := stream.Append(ctx, []byte("test"))

	// Should fail with context error
	require.Error(t, err)
}
