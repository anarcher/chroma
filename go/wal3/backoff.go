package wal3

import (
	"math"
	"math/rand"
	"sync/atomic"
	"time"
)

// ExponentialBackoff implements an exponential backoff algorithm.
type ExponentialBackoff struct {
	throughput float64
	headroom   float64
	iteration  atomic.Int64
}

// NewExponentialBackoff creates a new exponential backoff.
func NewExponentialBackoff(throughput, headroom float64) *ExponentialBackoff {
	return &ExponentialBackoff{
		throughput: throughput,
		headroom:   headroom,
	}
}

// ExponentialBackoffFromOptions creates an ExponentialBackoff from ThrottleOptions.
func ExponentialBackoffFromOptions(options ThrottleOptions) *ExponentialBackoff {
	return NewExponentialBackoff(float64(options.Throughput), float64(options.Headroom))
}

// Next returns the next backoff duration.
func (eb *ExponentialBackoff) Next() time.Duration {
	iteration := eb.iteration.Add(1)

	// Calculate base delay: 1 / headroom seconds, doubling each iteration
	baseDelay := 1.0 / eb.headroom
	multiplier := math.Pow(2, float64(iteration-1))
	delay := baseDelay * multiplier

	// Add jitter (0-50% of delay)
	jitter := rand.Float64() * 0.5 * delay
	delay += jitter

	// Cap at 60 seconds
	if delay > 60 {
		delay = 60
	}

	return time.Duration(delay * float64(time.Second))
}

// Reset resets the backoff iteration counter.
func (eb *ExponentialBackoff) Reset() {
	eb.iteration.Store(0)
}

// RetryWithBackoff retries an operation with exponential backoff.
func RetryWithBackoff(maxRetries int, options ThrottleOptions, fn func() error) error {
	backoff := ExponentialBackoffFromOptions(options)

	var lastErr error
	for i := 0; i < maxRetries; i++ {
		if err := fn(); err == nil {
			return nil
		} else {
			lastErr = err
		}

		if i < maxRetries-1 {
			time.Sleep(backoff.Next())
		}
	}

	return lastErr
}
