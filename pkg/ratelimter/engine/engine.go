package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/redis/go-redis/v9"
)

type APIIdentifier struct {
	Method string
	Route  string
}

type Config struct {
	Capacity       int64
	RefillTokens   int64
	RefillInterval time.Duration
	Cost           int64
}

type Engine struct {
	redisClient *redis.Client
	luaScript   *redisbucket.LuaScript
	config      Config
}

var ErrRedisUnavailable = errors.New("redis unavailable")

const maxSafeLuaInteger int64 = 1<<53 - 1 // 2^53-1

func isRedisUnavailable(err error) bool {
	var netErr net.Error

	return errors.As(err, &netErr)
}

func toTokenUnits(tokens int64) (int64, error) {
	if tokens <= 0 {
		return 0, errors.New("token value must be greater than zero")
	}

	if tokens > math.MaxInt64/int64(tokenbucket.TokenScale) {
		return 0, errors.New("token value exceeds supported range")
	}

	return tokens * int64(tokenbucket.TokenScale), nil
}

func New(
	redisClient *redis.Client,
	luaScript *redisbucket.LuaScript,
	config Config,
) (*Engine, error) {

	if redisClient == nil {
		return nil, errors.New("redis client cannot be nil")
	}

	if luaScript == nil {
		return nil, errors.New("lua script cannot be nil")
	}

	if config.Capacity <= 0 {
		return nil, errors.New("capacity must be greater than zero")
	}

	if config.RefillTokens <= 0 {
		return nil, errors.New("refill tokens must be greater than zero")
	}

	if config.RefillInterval <= 0 {
		return nil, errors.New("refill interval must be greater than zero")
	}

	if config.RefillInterval/time.Microsecond <= 0 {
		return nil, errors.New("refill interval must be at least one microsecond")
	}

	if config.Cost <= 0 || config.Cost > config.Capacity {
		return nil, errors.New("invalid request cost")
	}
	capacity, err := toTokenUnits(config.Capacity)
	if err != nil {
		return nil, err
	}

	// normalizing them to token scale.
	// stores normalized fixed-point values, while callers provide normal token values.
	refillTokens, err := toTokenUnits(config.RefillTokens)
	if err != nil {
		return nil, err
	}

	cost, err := toTokenUnits(config.Cost)
	if err != nil {
		return nil, err
	}

	if capacity > maxSafeLuaInteger ||
		refillTokens > maxSafeLuaInteger ||
		cost > maxSafeLuaInteger {
		return nil, errors.New("token value exceeds Lua safe integer range")
	}

	config.Capacity = capacity
	config.RefillTokens = refillTokens
	config.Cost = cost

	return &Engine{
		redisClient: redisClient,
		luaScript:   luaScript,
		config:      config,
	}, nil
}

func (e *Engine) Allow(
	ctx context.Context,
	identity string,
	api APIIdentifier,
) (*redisbucket.LuaResult, error) {

	// generate the bucket key.
	bucketKey, err := generateBucketKey(identity, api)
	if err != nil {
		return nil, fmt.Errorf("engine: failed to generate bucket key: %w", err)
	}

	// convert refill interval to microseconds since we take in microseconds in lua
	refillIntervalUs := int64(e.config.RefillInterval / time.Microsecond)
	if refillIntervalUs <= 0 {
		return nil, fmt.Errorf(
			"engine: invalid refill interval: %s (must be at least 1 microsecond)",
			e.config.RefillInterval,
		)
	}

	// execute the redis lua script.
	result, err := e.luaScript.Run(
		ctx,
		e.redisClient,
		bucketKey,
		e.config.Capacity,
		e.config.RefillTokens,
		refillIntervalUs,
		e.config.Cost,
	)
	if err != nil {

		// if redis is unavailable, we want fail open
		// errors like redis connection refused , redis timeouts
		if isRedisUnavailable(err) {
			return nil, fmt.Errorf("%w: %v", ErrRedisUnavailable, err)
		}
		return nil, fmt.Errorf(
			"engine: failed to execute rate limit script for API %s %s: %w",
			api.Method,
			api.Route,
			err,
		)
	}

	return result, nil

}
