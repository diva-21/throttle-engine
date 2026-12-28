# Distributed Rate Limiter in Go

A reusable distributed rate limiter built with **Go, Redis, Redis Lua, and Gin**. It implements the Token Bucket algorithm and provides atomic request limiting across multiple application instances.

## Features

- **Token Bucket Algorithm:** Supports configurable capacity, refill tokens, refill interval, and request cost.
- **Atomic Redis Execution:** Uses Redis Lua scripts to ensure token consumption and refill operations execute atomically.
- **Fixed-Point Arithmetic:** Uses integer-based token units to preserve fractional tokens and avoid floating-point precision issues.
- **Distributed Rate Limiting:** Multiple Go application instances share a common rate-limit bucket through Redis.
- **Identity-Based Limiting:** Applications provide their own identity implementation.
- **API-Level Isolation:** Rate limits are separated by identity, HTTP method, and API route.
- **Gin Middleware:** Provides an adapter for integrating rate limiting into Gin applications.
- **Redis Failure Handling:** Supports fail-open behavior for classified Redis connectivity failures.

## Architecture

```text
                  Incoming HTTP Request
                           |
                           v
                    Gin Middleware
                           |
                           v
                  Identity Provider
                           |
                           v
                    Rate Limiter
                       Engine
                           |
                           v
                   Generate Bucket Key
                           |
                           v
                     Redis Client
                           |
                           v
                  Redis Lua Script
                           |
                           v
                  Atomic Token Bucket
                           |
                 +---------+---------+
                 |                   |
                 v                   v
              Allowed             Rejected
                 |                   |
                 v                   v
             Continue           HTTP 429
```

### Distributed architecture

Multiple application instances connect to the same Redis instance.

```text
       Application A             Application B
             |                         |
             v                         v
        Rate Limiter              Rate Limiter
             |                         |
             +------------+------------+
                          |
                          v
                    Shared Redis
                          |
                          v
                  Atomic Lua Script
                          |
                          v
                 Shared Token Bucket
```

Redis Lua ensures that concurrent requests cannot consume more tokens than the bucket contains.

### Bucket identification

Each bucket is identified using:

- Application-provided identity
- HTTP method
- API route

The combination is hashed to generate a Redis key, keeping bucket keys compact and avoiding ambiguous key combinations.

## Technology Stack

| Technology | Purpose |
|---|---|
| Go | Core implementation |
| Redis | Shared bucket state |
| Redis Lua | Atomic token bucket operations |
| Gin | HTTP middleware integration |
| PostgreSQL | Not currently required by the implemented phases |

## Project Structure

```text
throttle-engine/
│
├── cmd/
│   └── server/
│
├── pkg/
│   ├── ratelimter/
│   │   ├── tokenbucket/
│   │   ├── engine/
│   │   └── ginmiddleware/
│   │
│   └── redisbucket/
│       └── scripts/
│           └── token_bucket.lua
│
├── scripts/
│
├── go.mod
├── go.sum
└── README.md
```

## Getting Started

### Prerequisites

- Go
- Redis
- Git

### 1. Clone the repository

```bash
git clone https://github.com/diva-21/throttle-engine.git
cd throttle-engine
```

### 2. Install dependencies

```bash
go mod download
```

### 3. Start Redis

Using Docker:

```bash
docker run --name throttle-redis \
  -p 6379:6379 \
  -d redis:7-alpine
```

Verify the Redis connection:

```bash
redis-cli ping
```

Expected:

```text
PONG
```

## Configuration

The rate limiter accepts the following configuration:

```go
engine.Config{
    Capacity:       10,
    RefillTokens:   2,
    RefillInterval: time.Minute,
    Cost:           1,
}
```

| Parameter | Description |
|---|---|
| Capacity | Maximum number of tokens in the bucket |
| RefillTokens | Number of tokens added per refill interval |
| RefillInterval | Time between refill intervals |
| Cost | Tokens consumed by each request |

The public configuration accepts whole-token values. Internally, token values are converted into fixed-point integer units using a scale of 1,000,000.

## Usage

### 1. Initialize Redis

```go
redisClient := redis.NewClient(&redis.Options{
    Addr:     "localhost:6379",
    Password: "",
})

defer redisClient.Close()
```

### 2. Load the Lua script

```go
luaScript, err := redisbucket.NewLuaScript()
if err != nil {
    log.Fatal(err)
}
```

The Lua script is embedded into the Go application using `go:embed`.

### 3. Create the rate limiter engine

```go
config := engine.Config{
    Capacity:       10,
    RefillTokens:   2,
    RefillInterval: time.Minute,
    Cost:           1,
}

limiter, err := engine.New(
    redisClient,
    luaScript,
    config,
)
if err != nil {
    log.Fatal(err)
}
```

### 4. Implement the Identity interface

The application defines its own identity extraction logic.

The rate limiter does not implement authentication or impose a particular identity mechanism.

Example:

```go
type HeaderIdentity struct{}

func (h HeaderIdentity) Identify(
    r *http.Request,
) (string, error) {
    userID := r.Header.Get("X-User-ID")

    if userID == "" {
        return "", errors.New("user identity missing")
    }

    return userID, nil
}
```

In production, use an identity obtained from your application's trusted authentication context rather than trusting an arbitrary client-provided header.

### 5. Integrate with Gin

```go
rateLimitMiddleware, err := ginmiddleware.New(
    limiter,
    HeaderIdentity{},
)
if err != nil {
    log.Fatal(err)
}

router := gin.Default()

router.Use(rateLimitMiddleware.Handler())

router.GET("/api/orders", func(c *gin.Context) {
    c.JSON(http.StatusOK, gin.H{
        "message": "Request allowed",
    })
})
```

### 6. Request handling

For each incoming request:

1. Middleware extracts the application identity.
2. Gin provides the HTTP method and normalized route.
3. The engine generates a unique Redis bucket key.
4. The Lua script executes atomically in Redis.
5. The engine returns the rate-limit decision.
6. Gin either continues the request or rejects it.

### HTTP Responses

| Status | Meaning |
|---|---|
| 200 | Request allowed, assuming the handler succeeds |
| 401 | Identity extraction failed |
| 429 | Rate limit exceeded |
| 500 | Rate limiter execution failed |

The middleware also exposes:

```text
X-RateLimit-Remaining
```

This header reports the remaining whole tokens.

Classified Redis connectivity failures follow the configured fail-open behavior.

## Testing

The project contains unit tests, middleware tests, and Redis integration tests.

### Run all tests

Redis must be running for the integration tests.

```bash
go test ./... -count=1 -v
```

### Run integration tests

```bash
go test ./pkg/ratelimter/integration -count=1 -v
```

### Phase 4 — Distributed Correctness

The following scenarios have been verified:

| Test scenario | Requests | Allowed | Rejected |
|---|---:|---:|---:|
| Concurrent requests | 100 | 100 | 0 |
| Concurrent requests | 1,000 | 100 | 900 |
| Concurrent requests | 10,000 | 100 | 9,900 |
| Different identities | 200 | 200 | 0 |
| Different APIs | 200 | 200 | 0 |
| Two Engine instances sharing Redis | 140 | 100 | 40 |

These tests demonstrate:

- Atomic token consumption under concurrent requests.
- Independent buckets for different identities.
- Independent buckets for different APIs.
- Shared global rate limits across independent Engine instances.

**Note:** The multi-instance integration test uses two Engine objects in one Go process connected to the same Redis server.

## Current Implementation Status

| Phase | Description | Status |
|---|---|---|
| Phase 1 | Pure Go Token Bucket | Complete |
| Phase 2 | Redis + Lua Atomic Execution | Complete |
| Phase 3 | Reusable Engine + Gin Middleware | Complete |
| Phase 4 | Distributed Correctness | Complete |

Race-detector validation on Windows remains pending.

## Future Improvements

Potential future extensions include:

- PostgreSQL-backed dynamic rate-limit policies.
- Transactional outbox for policy distribution.
- Multiple rate-limiting algorithms.
- Performance benchmarking and profiling.
- Additional framework integrations.
