package topology

import (
	"sync/atomic"
	"time"
)

// Breaker is a lock-free passive circuit breaker attached to each database Node.
// On the hot path, availability checks perform a single atomic load, and happy-path
// successes avoid unnecessary cache-line write invalidation.
type Breaker struct {
	threshold           uint64
	cooldown            time.Duration
	consecutiveFailures atomic.Uint64
	cooldownUntil       atomic.Int64
	trippedAt           atomic.Int64
}

// NewBreaker creates a passive circuit breaker that trips after threshold
// consecutive infrastructure failures and skips the node for cooldown.
// If threshold is 0 or cooldown <= 0, the breaker is disabled (always available).
func NewBreaker(threshold uint64, cooldown time.Duration) *Breaker {
	return &Breaker{
		threshold: threshold,
		cooldown:  cooldown,
	}
}

// IsAvailable reports whether the node is currently eligible for routing at nowNano.
func (b *Breaker) IsAvailable(nowNano int64) bool {
	if b == nil {
		return true
	}
	return b.cooldownUntil.Load() <= nowNano
}

// RecordSuccess resets consecutive failure tracking on a successful operation.
// Uses a read-before-write check so normal traffic does not dirty the cache line.
func (b *Breaker) RecordSuccess() {
	if b == nil {
		return
	}
	if b.consecutiveFailures.Load() != 0 {
		b.consecutiveFailures.Store(0)
	}
	if b.cooldownUntil.Load() != 0 {
		b.cooldownUntil.Store(0)
	}
}

// RecordSuccessSince resets failure tracking only if the operation started at or
// after the most recent circuit trip. This prevents slow pre-trip requests from
// prematurely clearing a newly opened cooldown window and causing node flapping.
func (b *Breaker) RecordSuccessSince(startedNano int64) {
	if b == nil {
		return
	}
	if tripped := b.trippedAt.Load(); tripped != 0 && startedNano < tripped {
		return
	}
	b.RecordSuccess()
}

// RecordFailure records an infrastructure failure at nowNano and returns true
// ONLY on the transition from available to cooldown, so CircuitBreakerTrips
// counts distinct trips rather than every failure during an open cooldown.
func (b *Breaker) RecordFailure(nowNano int64) bool {
	if b == nil || b.threshold == 0 || b.cooldown <= 0 {
		return false
	}
	failures := b.consecutiveFailures.Add(1)
	if failures < b.threshold {
		return false
	}

	newUntil := nowNano + int64(b.cooldown)
	for {
		oldUntil := b.cooldownUntil.Load()
		if oldUntil > nowNano {
			// Already in cooldown: extend deadline if newer, but do not double-count trip.
			if newUntil <= oldUntil || b.cooldownUntil.CompareAndSwap(oldUntil, newUntil) {
				return false
			}
			continue
		}
		if b.cooldownUntil.CompareAndSwap(oldUntil, newUntil) {
			b.trippedAt.Store(nowNano)
			return true
		}
	}
}

// Reset unconditionally clears failure counters and cooldown state.
func (b *Breaker) Reset() {
	if b == nil {
		return
	}
	b.consecutiveFailures.Store(0)
	b.cooldownUntil.Store(0)
	b.trippedAt.Store(0)
}

// ConsecutiveFailures returns the current consecutive failure count.
func (b *Breaker) ConsecutiveFailures() uint64 {
	if b == nil {
		return 0
	}
	return b.consecutiveFailures.Load()
}
