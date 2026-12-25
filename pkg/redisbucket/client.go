package redisbucket

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

type Cache struct {
	client *redis.Client
}

func InitReds(ctx context.Context, addr, pswd string) (*Cache, error) {
	if addr == "" {
		return nil, fmt.Errorf("redis address cant be empty")
	}

	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     pswd,
		DB:           0,
		PoolSize:     10,
		MinIdleConns: 2,
	})

	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("redis connection failed : %w", err)

	}

	fmt.Println("redis connected successfully")

	return &Cache{
		client: client,
	}, nil

}

func (c *Cache) Close() error {
	return c.client.Close()
}

func (c *Cache) Client() *redis.Client {
	return c.client
}
