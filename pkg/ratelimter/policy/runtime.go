package policy

import (
	"errors"
	"fmt"

	"github.com/diva-21/throttle-engine/pkg/redisbucket"
)

// policy.Policy of psgl repository to redis publisher accepted  redisbucket.RuntimePolicy
func ToRuntimePolicy(p *Policy) (redisbucket.RuntimePolicy, error) {
	if p == nil {
		return redisbucket.RuntimePolicy{}, errors.New("policy cannot be nil")
	}

	runtimePolicy := redisbucket.RuntimePolicy{
		Capacity:         int64(p.Capacity),
		RefillTokens:     int64(p.RefillTokens),
		RefillIntervalUs: p.RefillIntervalUs,
		Cost:             int64(p.Cost),
		Version:          p.Version,
		Active:           p.Status == StatusActive,
	}

	if err := runtimePolicy.Validate(); err != nil {
		return redisbucket.RuntimePolicy{}, fmt.Errorf(
			"convert policy %d to runtime policy: %w",
			p.ID,
			err,
		)
	}

	return runtimePolicy, nil
}
