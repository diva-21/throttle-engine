package engine

import "github.com/redis/go-redis/v9"

type Engine struct {
    redis *redis.Client
}

func New(client *redis.Client) *Engine {
    return &Engine{
        redis: client,
    }
}
