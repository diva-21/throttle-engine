
package tokenbucket

import (
	"testing"
	"time"
)

func newTestBucket(t *testing.T, cfg TokenBucketConfig, now time.Time) *TokenBucket {
	t.Helper()

	bucket, err := NewTokenBucketAt(cfg, now)
	if err != nil {
		t.Fatalf("failed to create bucket: %v", err)
	}

	return bucket
}

// --------------------------------------------------
// 1. Fractional Arithmetic Tests
// --------------------------------------------------

func TestRefillPreservesFractionalTokens(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: 3 * time.Second,
		Capacity:       TokenScale,
		RefillTokens:   TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	// Empty the bucket.
	bkt.AllowAt(start, TokenScale)

	tests := []struct {
		name            string
		elapsed         time.Duration
		expectedTokens  TokenUnits
		expectedRemainder int64
	}{
		{
			name:              "after one second",
			elapsed:           time.Second,
			expectedTokens:    333333,
			expectedRemainder: 1000000000,
		},
		{
			name:              "after two seconds",
			elapsed:           2 * time.Second,
			expectedTokens:    666666,
			expectedRemainder: 2000000000,
		},
		{
			name:              "after three seconds",
			elapsed:           3 * time.Second,
			expectedTokens:    TokenScale,
			expectedRemainder: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bkt.refill(start.Add(tt.elapsed))

			if bkt.tokens != tt.expectedTokens {
				t.Errorf("expected tokens %d, got %d",
					tt.expectedTokens, bkt.tokens)
			}

			if bkt.refillRemainder != tt.expectedRemainder {
				t.Errorf("expected remainder %d, got %d",
					tt.expectedRemainder, bkt.refillRemainder)
			}
		})
	}
}

func TestRepeatedFractionalRefills(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: 3 * time.Second,
		Capacity:       TokenScale,
		RefillTokens:   TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	// Empty the bucket.
	bkt.AllowAt(start, TokenScale)

	tests := []struct {
		name              string
		elapsed           time.Duration
		expectedTokens    TokenUnits
		expectedRemainder int64
	}{
		{"first refill", time.Second, 333333, 1000000000},
		{"second refill", time.Second, 666666, 2000000000},
		{"third refill", time.Second, TokenScale, 0},
	}

	currentTime := start

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			currentTime = currentTime.Add(tt.elapsed)

			bkt.refill(currentTime)

			if bkt.tokens != tt.expectedTokens {
				t.Errorf("expected tokens %d, got %d",
					tt.expectedTokens, bkt.tokens)
			}

			if bkt.refillRemainder != tt.expectedRemainder {
				t.Errorf("expected remainder %d, got %d",
					tt.expectedRemainder, bkt.refillRemainder)
			}
		})
	}
}

// --------------------------------------------------
// 2. Refill Accuracy Tests
// --------------------------------------------------

func TestRefillNeverExceedsCapacity(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: time.Second,
		Capacity:       5 * TokenScale,
		RefillTokens:   10 * TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	bkt.AllowAt(start, cfg.Capacity)

	bkt.refill(start.Add(10 * time.Second))

	if bkt.tokens != cfg.Capacity {
		t.Errorf("expected capacity %d, got %d",
			cfg.Capacity, bkt.tokens)
	}

	if bkt.refillRemainder != 0 {
		t.Errorf("expected remainder 0, got %d",
			bkt.refillRemainder)
	}
}

func TestRefillAtExactBoundary(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: 2 * time.Second,
		Capacity:       10 * TokenScale,
		RefillTokens:   2 * TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	bkt.AllowAt(start, cfg.Capacity)

	bkt.refill(start.Add(2 * time.Second))

	expected := TokenUnits(2 * TokenScale)

	if bkt.tokens != expected {
		t.Errorf("expected tokens %d, got %d",
			expected, bkt.tokens)
	}
}

func TestRefillWhileBucketIsFull(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: 3 * time.Second,
		Capacity:       TokenScale,
		RefillTokens:   TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	bkt.refill(start.Add(time.Second))

	if bkt.tokens != cfg.Capacity {
		t.Errorf("expected full capacity %d, got %d",
			cfg.Capacity, bkt.tokens)
	}

	if bkt.refillRemainder != 0 {
		t.Errorf("expected remainder 0, got %d",
			bkt.refillRemainder)
	}
}

func TestRejectedRequestAfterRefill(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: 2 * time.Second,
		Capacity:       10 * TokenScale,
		RefillTokens:   2 * TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	// Consume all tokens.
	if !bkt.AllowAt(start, cfg.Capacity) {
		t.Fatal("expected initial request to be allowed")
	}

	// Two seconds later, 2 tokens are refilled.
	now := start.Add(2 * time.Second)

	// Request costs 3 tokens, so it must be rejected.
	allowed := bkt.AllowAt(now, 3*TokenScale)

	if allowed {
		t.Fatal("expected request to be rejected")
	}

	expected := TokenUnits(2 * TokenScale)

	if bkt.tokens != expected {
		t.Errorf("expected tokens %d, got %d",
			expected, bkt.tokens)
	}
}

// --------------------------------------------------
// 3. Clock Variant Tests
// --------------------------------------------------

func TestRefillIgnoresBackwardClock(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: 10 * time.Second,
		Capacity:       10 * TokenScale,
		RefillTokens:   5 * TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	bkt.AllowAt(start, 5*TokenScale)

	beforeTokens := bkt.tokens
	beforeRefill := bkt.lastRefill
	beforeRemainder := bkt.refillRemainder

	bkt.refill(start.Add(-time.Second))

	if bkt.tokens != beforeTokens {
		t.Errorf("tokens changed: before=%d, after=%d",
			beforeTokens, bkt.tokens)
	}

	if !bkt.lastRefill.Equal(beforeRefill) {
		t.Error("lastRefill changed after backward clock")
	}

	if bkt.refillRemainder != beforeRemainder {
		t.Errorf("remainder changed: before=%d, after=%d",
			beforeRemainder, bkt.refillRemainder)
	}
}

func TestRefillWithZeroElapsedTime(t *testing.T) {
	cfg := TokenBucketConfig{
		RefillInterval: time.Second,
		Capacity:       10 * TokenScale,
		RefillTokens:   5 * TokenScale,
	}

	start := time.Now()
	bkt := newTestBucket(t, cfg, start)

	bkt.AllowAt(start, 5*TokenScale)

	beforeTokens := bkt.tokens
	beforeRefill := bkt.lastRefill
	beforeRemainder := bkt.refillRemainder

	bkt.refill(start)

	if bkt.tokens != beforeTokens {
		t.Errorf("tokens changed: before=%d, after=%d",
			beforeTokens, bkt.tokens)
	}

	if !bkt.lastRefill.Equal(beforeRefill) {
		t.Error("lastRefill changed unexpectedly")
	}

	if bkt.refillRemainder != beforeRemainder {
		t.Error("remainder changed unexpectedly")
	}
}
