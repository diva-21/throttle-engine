package redisbucket

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

type PolicyPublisher struct {
	client *redis.Client
	script *redis.Script
}

var (
	ErrStalePolicyVersion    = errors.New("stale policy version")
	ErrPolicyVersionConflict = errors.New("policy version conflict")
)

//go:embed scripts/publish_policy.lua
var publishPolicySource string

func NewPolicyPublisher(client *redis.Client) (*PolicyPublisher, error) {
	if client == nil {
		return nil, errors.New("redis client cannot be nil")
	}

	return &PolicyPublisher{
		client: client,
		script: redis.NewScript(publishPolicySource),
	}, nil
}

func (p *PolicyPublisher) Publish(
	ctx context.Context,
	policyKey string,
	policy RuntimePolicy,
) error {
	if p == nil || p.client == nil || p.script == nil {
		return errors.New("policy publisher is not initialized")
	}

	if policyKey == "" {
		return errors.New("policy key cannot be empty")
	}

	if err := policy.Validate(); err != nil {
		return fmt.Errorf("invalid runtime policy: %w", err)
	}

	active := "0"
	if policy.Active {
		active = "1"
	}

	result, err := p.script.Run(
		ctx,
		p.client,
		[]string{policyKey},
		strconv.FormatInt(policy.Capacity, 10),
		strconv.FormatInt(policy.RefillTokens, 10),
		strconv.FormatInt(policy.RefillIntervalUs, 10),
		strconv.FormatInt(policy.Cost, 10),
		strconv.FormatInt(policy.Version, 10),
		active,
	).Int()

	if err != nil {
		return fmt.Errorf("publish runtime policy: %w", err)
	}

	switch result {
	case 1:
		// new config published
		return nil

	case 2:
		// process again if its the same identical version
		return nil

	case 0:
		// older version catch
		return ErrStalePolicyVersion

	case -1:
		// version conflict catch
		return ErrPolicyVersionConflict

	default:
		// any other error
		return fmt.Errorf("unexpected policy publisher result: %d", result)
	}
}
