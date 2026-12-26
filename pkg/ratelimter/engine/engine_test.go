package engine

// tests for : rejects invalid dependencies and configurations,
//  and that normal token values are correctly converted into fixed-point units.
import (
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/redis/go-redis/v9"
)

func TestNewValidConfig(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	script, err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	cfg := Config{
		Capacity:       10,
		RefillTokens:   2,
		RefillInterval: time.Minute,
		Cost:           1,
	}

	e, err := New(client, script, cfg)
	if err != nil {
		t.Fatalf("expected valid engine, got error: %v", err)
	}

	if e.config.Capacity != 10*int64(tokenbucket.TokenScale) {
		t.Errorf("incorrect capacity normalization: got %d", e.config.Capacity)
	}

	if e.config.RefillTokens != 2*int64(tokenbucket.TokenScale) {
		t.Errorf("incorrect refill normalization: got %d", e.config.RefillTokens)
	}

	if e.config.Cost != int64(tokenbucket.TokenScale) {
		t.Errorf("incorrect cost normalization: got %d", e.config.Cost)
	}
}

func TestNewInvalidConfig(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	script, err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	tests := []struct {
		name   string
		config Config
	}{
		{
			name: "zero capacity",
			config: Config{
				Capacity: 0, RefillTokens: 2,
				RefillInterval: time.Minute, Cost: 1,
			},
		},
		{
			name: "negative capacity",
			config: Config{
				Capacity: -1, RefillTokens: 2,
				RefillInterval: time.Minute, Cost: 1,
			},
		},
		{
			name: "zero refill tokens",
			config: Config{
				Capacity: 10, RefillTokens: 0,
				RefillInterval: time.Minute, Cost: 1,
			},
		},
		{
			name: "zero refill interval",
			config: Config{
				Capacity: 10, RefillTokens: 2,
				RefillInterval: 0, Cost: 1,
			},
		},
		{
			name: "sub-microsecond refill interval",
			config: Config{
				Capacity: 10, RefillTokens: 2,
				RefillInterval: time.Nanosecond, Cost: 1,
			},
		},
		{
			name: "zero request cost",
			config: Config{
				Capacity: 10, RefillTokens: 2,
				RefillInterval: time.Minute, Cost: 0,
			},
		},
		{
			name: "cost exceeds capacity",
			config: Config{
				Capacity: 10, RefillTokens: 2,
				RefillInterval: time.Minute, Cost: 11,
			},
		},
		{
			name: "value exceeds Lua safe integer range",
			config: Config{
				Capacity: 9_007_199_255, RefillTokens: 2,
				RefillInterval: time.Minute, Cost: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(client, script, tt.config)
			if err == nil {
				t.Fatal("expected configuration validation error")
			}
		})
	}
}

func TestNewNilDependencies(t *testing.T) {
	cfg := Config{
		Capacity:       10,
		RefillTokens:   2,
		RefillInterval: time.Minute,
		Cost:           1,
	}

	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	script, err := redisbucket.NewLuaScript()
	if err != nil {
		t.Fatalf("failed to load Lua script: %v", err)
	}

	t.Run("nil redis client", func(t *testing.T) {
		_, err := New(nil, script, cfg)
		if err == nil {
			t.Fatal("expected error for nil Redis client")
		}
	})

	t.Run("nil Lua script", func(t *testing.T) {
		_, err := New(client, nil, cfg)
		if err == nil {
			t.Fatal("expected error for nil Lua script")
		}
	})
}
