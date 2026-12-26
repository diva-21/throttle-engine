package ginmiddleware

// tests for :
// - Identity extraction failure returns 401.
// - Redis unavailable follows fail-open behavior.
import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/engine"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

type testIdentity struct {
	returnError bool
}

func (i testIdentity) Identify(r *http.Request) (string, error) {
	if i.returnError {
		return "", errors.New("identity extraction failed")
	}

	return r.Header.Get("X-Test-User"), nil
}

func setupMiddleware(
	t *testing.T,
	redisAddr string,
	identity engine.Identity,
) (*Middleware, *redis.Client) {
	t.Helper()

	client := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})

	script , err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	limiter, err := engine.New(client, script, engine.Config{
		Capacity:       10,
		RefillTokens:   2,
		RefillInterval: time.Minute,
		Cost:           1,
	})
	if err != nil {
		client.Close()
		t.Fatalf("failed to create engine: %v", err)
	}

	middleware, err := New(limiter, identity)
	if err != nil {
		client.Close()
		t.Fatalf("failed to create middleware: %v", err)
	}

	return middleware, client
}

func TestMiddlewareIdentityFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	middleware, client := setupMiddleware(
		t,
		"localhost:6379",
		testIdentity{returnError: true},
	)
	defer client.Close()

	router := gin.New()
	router.GET("/test", middleware.Handler(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}
}

func TestMiddlewareRedisFailureOpen(t *testing.T) {
	gin.SetMode(gin.TestMode)

	middleware, client := setupMiddleware(
		t,
		"127.0.0.1:1",
		testIdentity{},
	)
	defer client.Close()

	router := gin.New()
	router.GET("/test", middleware.Handler(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.Header.Set("X-Test-User", "user:fail-open")

	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected fail-open response 200, got %d", rec.Code)
	}
}
