package redisbucket

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
)

// PolicyPublisher tests:
//
//  1. TestPolicyPublisher_PublishNewerVersion
//     Verifies that a newer policy version successfully replaces the existing Redis configuration.
//
//  2. TestPolicyPublisher_RejectsStaleVersion
//     Ensures an older policy version cannot overwrite a newer configuration in Redis.
//
//  3. TestPolicyPublisher_IdempotentPublication
//     Verifies that publishing the same policy version with identical configuration multiple times is safe.
//
//  4. TestPolicyPublisher_RejectsVersionConflict
//     Ensures the same policy version cannot be published with different configuration values.
//
//  5. TestPolicyPublisher_PublishesInactivePolicy
//     Verifies that an inactive policy is published correctly while retaining its version in Redis.
// 
func setupPolicyPublisher(t *testing.T) (*PolicyPublisher, *redis.Client) {
	t.Helper()

	client := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "", // Add your Redis password if configured.
		DB:       0,
	})

	ctx := context.Background()

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Fatalf("Redis connection failed: %v", err)
	}

	t.Cleanup(func() {
		_ = client.Close()
	})

	publisher, err := NewPolicyPublisher(client)
	if err != nil {
		t.Fatalf("NewPolicyPublisher() error = %v", err)
	}

	return publisher, client
}

// test key for each test and will be deleted when a test concludes
func setupTestPolicyKey(t *testing.T, client *redis.Client) string {
	t.Helper()

	key := fmt.Sprintf("ratelimiter:policy:v1:test:%s", t.Name())

	t.Cleanup(func() {
		if err := client.Del(context.Background(), key).Err(); err != nil {
			t.Errorf("failed to clean up Redis test key %q: %v", key, err)
		}
	})

	return key
}

func validRuntimePolicy(version int64) RuntimePolicy {
	return RuntimePolicy{
		Capacity:         10_000_000,
		RefillTokens:     1_000_000,
		RefillIntervalUs: 60_000_000,
		Cost:             1_000_000,
		Version:          version,
		Active:           true,
	}
}

func TestPolicyPublisher_PublishNewerVersion(t *testing.T) {
	publisher, client := setupPolicyPublisher(t)
	ctx := context.Background()
	key := setupTestPolicyKey(t, client)

	policy := validRuntimePolicy(1)

	if err := publisher.Publish(ctx, key, policy); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	// Publish version 2 with updated capacity.
	policy.Capacity = 20_000_000
	policy.Version = 2

	if err := publisher.Publish(ctx, key, policy); err != nil {
		t.Fatalf("Publish() version 2 error = %v", err)
	}

	storedVersion, err := client.HGet(ctx, key, "version").Result()
	if err != nil {
		t.Fatalf("HGet(version) error = %v", err)
	}

	if storedVersion != "2" {
		t.Fatalf("stored version = %s, want 2", storedVersion)
	}

	storedCapacity, err := client.HGet(ctx, key, "capacity").Result()
	if err != nil {
		t.Fatalf("HGet(capacity) error = %v", err)
	}

	if storedCapacity != "20000000" {
		t.Fatalf("stored capacity = %s, want 20000000", storedCapacity)
	}
}

func TestPolicyPublisher_RejectsStaleVersion(t *testing.T) {
	publisher, client := setupPolicyPublisher(t)
	ctx := context.Background()
	key := setupTestPolicyKey(t, client)

	newPolicy := validRuntimePolicy(2)
	newPolicy.Capacity = 20_000_000

	if err := publisher.Publish(ctx, key, newPolicy); err != nil {
		t.Fatalf("Publish(version 2) error = %v", err)
	}

	oldPolicy := validRuntimePolicy(1)

	err := publisher.Publish(ctx, key, oldPolicy)

	if !errors.Is(err, ErrStalePolicyVersion) {
		t.Fatalf("error = %v, want ErrStalePolicyVersion", err)
	}

	storedCapacity, err := client.HGet(ctx, key, "capacity").Result()
	if err != nil {
		t.Fatalf("HGet(capacity) error = %v", err)
	}

	if storedCapacity != "20000000" {
		t.Fatalf("stale event overwrote capacity: got %s", storedCapacity)
	}
}

func TestPolicyPublisher_IdempotentPublication(t *testing.T) {
	publisher, client := setupPolicyPublisher(t)
	ctx := context.Background()
	key := setupTestPolicyKey(t, client)

	policy := validRuntimePolicy(1)

	if err := publisher.Publish(ctx, key, policy); err != nil {
		t.Fatalf("first Publish() error = %v", err)
	}

	if err := publisher.Publish(ctx, key, policy); err != nil {
		t.Fatalf("second Publish() error = %v, want idempotent success", err)
	}
}

func TestPolicyPublisher_RejectsVersionConflict(t *testing.T) {
	publisher, client := setupPolicyPublisher(t)
	ctx := context.Background()
	key := setupTestPolicyKey(t, client)

	policy := validRuntimePolicy(1)

	if err := publisher.Publish(ctx, key, policy); err != nil {
		t.Fatalf("first Publish() error = %v", err)
	}

	// Same version, different configuration.
	policy.Capacity = 50_000_000

	err := publisher.Publish(ctx, key, policy)

	if !errors.Is(err, ErrPolicyVersionConflict) {
		t.Fatalf("error = %v, want ErrPolicyVersionConflict", err)
	}
}

func TestPolicyPublisher_PublishesInactivePolicy(t *testing.T) {
	publisher, client := setupPolicyPublisher(t)
	ctx := context.Background()
	key := setupTestPolicyKey(t, client)

	policy := validRuntimePolicy(2)
	policy.Active = false

	if err := publisher.Publish(ctx, key, policy); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	active, err := client.HGet(ctx, key, "active").Result()
	if err != nil {
		t.Fatalf("HGet(active) error = %v", err)
	}

	if active != "0" {
		t.Fatalf("active = %s, want 0", active)
	}

	version, err := client.HGet(ctx, key, "version").Result()
	if err != nil {
		t.Fatalf("HGet(version) error = %v", err)
	}

	if version != "2" {
		t.Fatalf("version = %s, want 2", version)
	}
}
