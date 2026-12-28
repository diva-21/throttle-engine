package integration_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/engine"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/redis/go-redis/v9"
)

func createTestLimiter(t *testing.T, config engine.Config) *engine.Engine {
	t.Helper()

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: os.Getenv("REDIS_PASSWORD"),
	})

	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("Redis connection failed: %v", err)
	}

	luaScript, err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	limiter, err := engine.New(client, luaScript, config)
	if err != nil {
		t.Fatalf("failed to create rate limiter: %v", err)
	}

	return limiter
}
