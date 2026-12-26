// test for
// Sends 10 concurrent identical requests (same user, method, route) against a bucket
// with capacity 1, cost 1, and a 1-hour refill to verify atomic rate limiting (only 1 allowed)
package ginmiddleware

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/engine"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

func TestConcurrentRequestsCannotOverspend(t *testing.T) {
	gin.SetMode(gin.TestMode)

	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	// Skip if Redis is not running.
	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Skipf("Redis unavailable: %v", err)
	}

	script, err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	limiter, err := engine.New(client, script, engine.Config{
		Capacity:       1,
		RefillTokens:   1,
		RefillInterval: time.Hour,
		Cost:           1,
	})
	if err != nil {
		t.Fatalf("failed to create engine: %v", err)
	}

	identityProvider := testIdentity{}

	middleware, err := New(limiter, identityProvider)
	if err != nil {
		t.Fatalf("failed to create middleware: %v", err)
	}

	router := gin.New()

	router.GET("/test", middleware.Handler(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	const totalRequests = 10

	var allowed atomic.Int64
	var rejected atomic.Int64
	var unexpected atomic.Int64

	var wg sync.WaitGroup

	// Unique identity ensures this test gets its own bucket.
	userID := fmt.Sprintf("user:%s:%d", t.Name(), time.Now().UnixNano())

	for i := 0; i < totalRequests; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			req := httptest.NewRequest(http.MethodGet, "/test", nil)
			req.Header.Set("X-Test-User", userID)

			rec := httptest.NewRecorder()

			router.ServeHTTP(rec, req)

			switch rec.Code {
			case http.StatusOK:
				allowed.Add(1)

			case http.StatusTooManyRequests:
				rejected.Add(1)

			default:
				unexpected.Add(1)
			}
		}()
	}

	wg.Wait()

	if unexpected.Load() != 0 {
		t.Fatalf("unexpected responses: %d", unexpected.Load())
	}

	if allowed.Load() != 1 {
		t.Errorf("expected 1 allowed request, got %d", allowed.Load())
	}

	if rejected.Load() != 9 {
		t.Errorf("expected 9 rejected requests, got %d", rejected.Load())
	}
}
