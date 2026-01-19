package durablestreams

import (
	"context"
	"math"
	"math/rand"
	"time"
)

// isRetryableStatus returns true if the HTTP status code indicates a transient error
// that should be retried.
func isRetryableStatus(statusCode int) bool {
	switch statusCode {
	case 429, // Too Many Requests
		500, // Internal Server Error
		502, // Bad Gateway
		503, // Service Unavailable
		504: // Gateway Timeout
		return true
	default:
		return false
	}
}

// calculateBackoff calculates the delay for the next retry using exponential backoff
// with jitter.
func calculateBackoff(attempt int, policy RetryPolicy) time.Duration {
	// Base delay with exponential increase
	delay := float64(policy.InitialDelay) * math.Pow(policy.Multiplier, float64(attempt))

	// Cap at max delay
	if delay > float64(policy.MaxDelay) {
		delay = float64(policy.MaxDelay)
	}

	// Add jitter (±25%)
	jitter := delay * 0.25 * (rand.Float64()*2 - 1)
	delay += jitter

	return time.Duration(delay)
}

// shouldRetry determines if a request should be retried based on the error and policy.
func shouldRetry(statusCode int, attempt int, policy RetryPolicy) bool {
	if attempt >= policy.MaxRetries {
		return false
	}
	return isRetryableStatus(statusCode)
}

// sleepWithContext sleeps for the specified duration, but returns early if the
// context is cancelled.
func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
