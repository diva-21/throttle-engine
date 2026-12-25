package tokenbucket

import (
	"errors"
	"math/big"
	"time"
)

type TokenUnits int64

const TokenScale TokenUnits = 1_000_000

type TokenBucketConfig struct {
	RefillInterval time.Duration
	Capacity       TokenUnits
	RefillTokens   TokenUnits
}

type TokenBucket struct {
	config          TokenBucketConfig
	lastRefill      time.Time
	tokens          TokenUnits
	refillRemainder int64
}

func NewTokenBucketAt(cfg TokenBucketConfig, now time.Time) (*TokenBucket, error) {
	if cfg.RefillInterval <= 0 {
		return nil, errors.New("RefillInterval must be greater than 0")
	}
	if cfg.Capacity <= 0 {
		return nil, errors.New("Capacity must be greater than 0")
	}
	if cfg.RefillTokens <= 0 {
		return nil, errors.New("RefillTokens must be greater than 0")
	}

	return &TokenBucket{
		config:     cfg,
		lastRefill: now,
		tokens:     cfg.Capacity,
	}, nil
}

func (b *TokenBucket) refill(now time.Time) {
	// check on time
	if !now.After(b.lastRefill) {
		// caution for negative timestamps
		return
	}

	// tokens already full
	if b.tokens >= b.config.Capacity {
		b.tokens = b.config.Capacity
		b.lastRefill = now
		b.refillRemainder = 0
		return
	}

	elapsedTime := now.Sub(b.lastRefill)
	elapsedTimeNs := int64(elapsedTime)

	intervalNs := int64(b.config.RefillInterval)

	// numerator = elapsedNs * reflTokens + previousReminder (if any)
	// denominator = intervalNs
	//
	// earned := (elapsedNs * refillTokens) + prevReminder  / intervalNs
	//
	numerator := new(big.Int).Mul(
		big.NewInt(elapsedTimeNs),
		big.NewInt(int64(b.config.RefillTokens)),
	)

	numerator.Add(numerator, big.NewInt(b.refillRemainder))

	denominator := big.NewInt(intervalNs)

	earned := new(big.Int)
	remainder := new(big.Int)

	earned.QuoRem(numerator, denominator, remainder)

	// save back the fractional refill part
	b.refillRemainder = remainder.Int64()

	remaining := b.config.Capacity - b.tokens

	// if earned>= remaining :
	// then it means we have extra earned than the capacity ,
	// so we just tokens = capacity
	// 	else :
	// we just add to the tokens i.e tokens += earned

	if earned.Cmp(big.NewInt(int64(remaining))) >= 0 {
		b.tokens = b.config.Capacity
		b.refillRemainder = 0
	} else {
		b.tokens += TokenUnits(earned.Int64())
	}

	b.lastRefill = now
}
func (b *TokenBucket) AllowAt(now time.Time, cost TokenUnits) bool {
	// fmt.Println("current bucket state is :", b)

	if cost <= 0 {
		return false
	}
	// There are two conditions:
	// 1. Current tokens >= Request cost
	// 2. Request cost <= Bucket capacity

	if cost > b.config.Capacity {
		return false
	}

	// refill first before checking the available tokens
	//
	b.refill(now)

	if b.tokens < cost {
		return false
	}

	b.tokens -= cost

	return true

}

func NewTokenBucket(cfg TokenBucketConfig) (*TokenBucket, error) {
	return NewTokenBucketAt(cfg, time.Now())
}
