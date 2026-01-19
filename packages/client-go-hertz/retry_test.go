package durablestreams

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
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
