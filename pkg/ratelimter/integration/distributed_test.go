/*
Phase 4 — Distributed Correctness
Goal: Prove global rate-limit enforcement under concurrency.

Test Coverage:

Step 1 — Concurrent Requests

	[PASS] 100 concurrent requests

Step 2 — High-load Concurrency

	[PASS] 1,000 concurrent requests
	[PASS] 10,000 concurrent requests

Step 3 — Bucket Isolation

	[PASS] Different identities have independent buckets
	[PASS] Different APIs have independent buckets

Step 4 — Multi-instance Correctness

	[PASS] Two Engine instances share one global Redis limit

Result:

	All Phase 4 integration tests passed.
*/

package integration_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/engine"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/redis/go-redis/v9"
)

func runConcurrentRequests(t *testing.T, totalRequests int) {
	t.Helper()

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: os.Getenv("REDIS_PASSWORD"),
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Minute,
	)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("Redis connection failed: %v", err)
	}

	luaScript, err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	limiter, err := engine.New(
		client,
		luaScript,
		engine.Config{
			Capacity:       100,
			RefillTokens:   1,
			RefillInterval: time.Minute,
			Cost:           1,
		},
	)
	if err != nil {
		t.Fatalf("failed to create engine: %v", err)
	}

	identity := fmt.Sprintf(
		"phase4-%s-%d",
		t.Name(),
		time.Now().UnixNano(),
	)

	api := engine.APIIdentifier{
		Method: "GET",
		Route:  "/api/test",
	}

	var allowed atomic.Int64
	var rejected atomic.Int64

	var wg sync.WaitGroup
	start := make(chan struct{})
	errCh := make(chan error, totalRequests)

	for i := 0; i < totalRequests; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start

			result, err := limiter.Allow(ctx, identity, api)
			if err != nil {
				errCh <- err
				return
			}

			if result.Allowed {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("request failed: %v", err)
	}

	t.Logf("Total requests: %d", totalRequests)
	t.Logf("Allowed: %d", allowed.Load())
	t.Logf("Rejected: %d", rejected.Load())

	if allowed.Load() != 100 {
		t.Errorf("expected 100 allowed, got %d", allowed.Load())
	}

	if rejected.Load() != int64(totalRequests-100) {
		t.Errorf("expected %d rejected, got %d",
			totalRequests-100, rejected.Load())
	}
}

func TestConcurrent100Requests(t *testing.T) {
	runConcurrentRequests(t, 100)
}

func TestConcurrent1000Requests(t *testing.T) {
	runConcurrentRequests(t, 1000)
}

func TestConcurrent10000Requests(t *testing.T) {
	runConcurrentRequests(t, 10000)
}

func TestDifferentIdentitiesHaveIndependentBuckets(t *testing.T) {
	config := engine.Config{
		Capacity:       100,
		RefillTokens:   1,
		RefillInterval: time.Minute,
		Cost:           1,
	}
	limiter := createTestLimiter(t, config)

	api := engine.APIIdentifier{
		Method: "GET",
		Route:  "/api/test",
	}

	identities := []string{"user-A", "user-B"}

	for _, identity := range identities {
		allowed := 0

		for i := 0; i < 100; i++ {
			result, err := limiter.Allow(
				context.Background(),
				identity,
				api,
			)
			if err != nil {
				t.Fatalf("Allow failed for %s: %v", identity, err)
			}

			if result.Allowed {
				allowed++
			}
		}

		if allowed != 100 {
			t.Errorf("%s: expected 100 allowed, got %d", identity, allowed)
		}
	}
}

func TestDifferentAPIsHaveIndependentBuckets(t *testing.T) {

	config := engine.Config{
		Capacity:       100,
		RefillTokens:   1,
		RefillInterval: time.Minute,
		Cost:           1,
	}
	limiter := createTestLimiter(t, config)

	identity := "same-user"

	apis := []engine.APIIdentifier{
		{Method: "GET", Route: "/api/orders"},
		{Method: "GET", Route: "/api/products"},
	}

	for _, api := range apis {
		allowed := 0

		for i := 0; i < 100; i++ {
			result, err := limiter.Allow(
				context.Background(),
				identity,
				api,
			)
			if err != nil {
				t.Fatalf("Allow failed for API %s: %v", api.Route, err)
			}

			if result.Allowed {
				allowed++
			}
		}

		if allowed != 100 {
			t.Errorf("%s: expected 100 allowed, got %d", api.Route, allowed)
		}
	}
}

func TestMultipleInstancesShareGlobalLimit(t *testing.T) {
	config := engine.Config{
		Capacity:       100,
		RefillTokens:   1,
		RefillInterval: time.Minute,
		Cost:           1,
	}

	// Simulate two independent Go application instances.
	instanceA := createTestLimiter(t, config)
	instanceB := createTestLimiter(t, config)

	// Both instances use the same identity and API.
	identity := fmt.Sprintf(
		"phase4-multi-instance-%s-%d",
		t.Name(),
		time.Now().UnixNano(),
	)

	api := engine.APIIdentifier{
		Method: "GET",
		Route:  "/api/test",
	}

	const (
		requestsPerInstance = 70
		totalRequests       = requestsPerInstance * 2
		expectedAllowed     = 100
		expectedRejected    = totalRequests - expectedAllowed
	)

	var allowed atomic.Int64
	var rejected atomic.Int64

	var wg sync.WaitGroup

	start := make(chan struct{})
	errCh := make(chan error, totalRequests)

	// Launch requests against instance A.
	for i := 0; i < requestsPerInstance; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			result, err := instanceA.Allow(
				context.Background(),
				identity,
				api,
			)
			if err != nil {
				errCh <- fmt.Errorf("instance A: %w", err)
				return
			}

			if result.Allowed {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}

	// Launch requests against instance B.
	for i := 0; i < requestsPerInstance; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			result, err := instanceB.Allow(
				context.Background(),
				identity,
				api,
			)
			if err != nil {
				errCh <- fmt.Errorf("instance B: %w", err)
				return
			}

			if result.Allowed {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}

	// Start both instances simultaneously.
	close(start)

	wg.Wait()
	close(errCh)

	// Check execution errors.
	for err := range errCh {
		t.Error(err)
	}

	t.Logf("Total requests: %d", totalRequests)
	t.Logf("Allowed globally: %d", allowed.Load())
	t.Logf("Rejected globally: %d", rejected.Load())

	if allowed.Load() != expectedAllowed {
		t.Errorf(
			"expected %d globally allowed requests, got %d",
			expectedAllowed,
			allowed.Load(),
		)
	}

	if rejected.Load() != expectedRejected {
		t.Errorf(
			"expected %d globally rejected requests, got %d",
			expectedRejected,
			rejected.Load(),
		)
	}
}
