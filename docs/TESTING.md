# Integration Testing — Distributed Rate Limiter

## Overview

The integration tests verify the correctness of the distributed rate limiter using a real Redis instance and the Redis Lua token bucket implementation.

These tests focus on concurrency, bucket isolation, and global rate-limit enforcement.

## Prerequisites

- Go installed
- Redis running locally
- Project dependencies installed

Start Redis using Docker:

```bash
docker run --name throttle-redis -p 6379:6379 -d redis:7-alpine
```

Verify Redis:

```bash
redis-cli ping
```

Expected:

```text
PONG
```

## Running Tests

Run all integration tests:

```bash
go test ./pkg/ratelimter/integration -count=1 -v
```

Run the complete project test suite:

```bash
go test ./... -count=1 -v
```

The `-count=1` flag disables Go's test-result caching.

## Test Scenarios

### 1. Concurrent Request Handling

Verifies that concurrent requests cannot consume more tokens than the configured bucket capacity.

Configuration:

- Capacity: 100 tokens
- Refill tokens: 1
- Refill interval: 1 minute
- Request cost: 1 token

| Concurrent requests | Expected allowed | Expected rejected |
|---:|---:|---:|
| 100 | 100 | 0 |
| 1,000 | 100 | 900 |
| 10,000 | 100 | 9,900 |

### 2. Identity Isolation

Verifies that different identities accessing the same API receive independent rate-limit buckets.

Expected result:

- User A: 100 allowed requests.
- User B: 100 allowed requests.

### 3. API Isolation

Verifies that the same identity accessing different APIs receives independent rate-limit buckets.

Test APIs:

- GET /api/orders
- GET /api/products

Expected result:

- Orders API: 100 allowed requests.
- Products API: 100 allowed requests.

### 4. Multi-Instance Global Limit

Verifies that two independent Engine instances share the same Redis bucket.

Configuration:

- Instance A: 70 requests.
- Instance B: 70 requests.
- Shared bucket capacity: 100 tokens.

Expected combined result:

- Total requests: 140.
- Allowed: 100.
- Rejected: 40.

The individual allocation between instances is nondeterministic. Only the combined result is asserted.

**Note:** This test uses two separate Engine objects and Redis clients within one Go process. It does not launch separate operating-system processes.

## Verified Test Results

The following results were observed during Phase 4 integration testing:

| Test | Requests | Allowed | Rejected | Result |
|---|---:|---:|---:|---|
| Concurrent requests | 100 | 100 | 0 | PASS |
| Concurrent requests | 1,000 | 100 | 900 | PASS |
| Concurrent requests | 10,000 | 100 | 9,900 | PASS |
| Different identities | 200 | 200 | 0 | PASS |
| Different APIs | 200 | 200 | 0 | PASS |
| Multi-instance global limit | 140 | 100 | 40 | PASS |

## Important Notes

- Integration tests require a reachable Redis instance.
- Tests use unique identities to avoid collisions with previously stored Redis bucket state.
- The test configuration uses a one-minute refill interval to prevent meaningful refilling during these short test runs.
- Redis Lua scripts provide atomic bucket operations.
- Race-detector validation on Windows remains pending due to the local CGO/GCC environment issue.
