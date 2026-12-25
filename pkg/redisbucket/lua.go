package redisbucket

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"

	"github.com/redis/go-redis/v9"
)

type LuaScript struct {
	script *redis.Script
}

type LuaResult struct {
	Allowed             bool  `json:"allowed"`
	RemainingTokenUnits int64 `json:"remaining_token_units"`
}

func parseLuaResult(raw interface{}) (*LuaResult, error) {
	values, ok := raw.([]interface{})
	if !ok || len(values) != 2 {
		return nil, fmt.Errorf("unexpected Lua response format: %v", raw)
	}

	allowed, ok := values[0].(int64)
	if !ok {
		return nil, fmt.Errorf("invalid allowed value: %v", values[0])
	}

	remainingStr, ok := values[1].(string)
	if !ok {
		return nil, fmt.Errorf("invalid remaining tokens value: %v", values[1])
	}

	remaining, err := strconv.ParseInt(remainingStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to parse remaining tokens: %w", err)
	}

	if allowed != 0 && allowed != 1 {
		return nil, fmt.Errorf("invalid allowed flag: %d", allowed)
	}

	return &LuaResult{
		Allowed:             allowed == 1,
		RemainingTokenUnits: remaining,
	}, nil
}

func NewLuaScript() (*LuaScript, error) {
	src, err := os.ReadFile("scripts/token_bucket.lua")
	if err != nil {
		log.Fatalf("failed to find token bucket's lua script")
		return nil, err
	}

	return &LuaScript{
		script: redis.NewScript(string(src)),
	}, nil
}

func (l *LuaScript) Run(
	ctx context.Context,
	redisClient *redis.Client,
	indentifierKey string,
	capacity,
	refillTokens,
	refillIntervalUs, // in microseconds
	cost int64) (*LuaResult, error) {
	result, err := l.script.Run(
		ctx,
		redisClient,
		[]string{indentifierKey},
		capacity,
		refillTokens,
		refillIntervalUs,
		cost,
	).Result()

	if err != nil {
		return nil, fmt.Errorf("failed to execute token bucket Lua script: %w", err)
	}

	return parseLuaResult(result)
}
