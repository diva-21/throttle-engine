package main

import (
	"context"
	"fmt"
	"log"
	"os"
	_ "sync"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/joho/godotenv"
)

func main() {
	fmt.Println("Starting Throttle engine...")

	if err := godotenv.Load(); err != nil {
		log.Fatal("Error in loading the env")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Redis Connection
	redisAddr := os.Getenv("REDIS_ADDR")
	redisPswd := os.Getenv("REDIS_PASSWORD")

	redisClient, err := redisbucket.InitReds(ctx, redisAddr, redisPswd)

	if err != nil {
		log.Fatalf("redis connection failed : %v", err)
	}

	defer func() {
		if err := redisClient.Close(); err != nil {
			log.Fatalf("redis close error : %v", err)
		}
	}()

	// rateLimiterEng := engine.New(redisClient.Client())

	// _ = rateLimiterEng

	// temporary bucket configuration for testing
	capacity := int64(1 * int64(tokenbucket.TokenScale))
	refillTokens := int64(1 * int64(tokenbucket.TokenScale))
	refillIntervalUs := int64(60 * 60 * time.Second / time.Microsecond)
	cost := int64(tokenbucket.TokenScale)

	luaScript, err := redisbucket.NewLuaScript()
	if err != nil {
		log.Fatal("Lua script loading failed:", err)
	}
	indentityKey := "ratelimiter:bucket:101"
	result, err := luaScript.Run(
		ctx,
		redisClient.Client(),
		indentityKey,
		capacity,
		refillTokens,
		refillIntervalUs,
		cost,
	)

	if err != nil {
		log.Fatal("Lua execution failed:", err)
	}

	fmt.Println("Lua result:", result)
	fmt.Println("Allowed:", result.Allowed)

	fmt.Printf("Remaining tokens: %.6f\n",
		float64(result.RemainingTokenUnits)/float64(tokenbucket.TokenScale),
	)

	// var wg sync.WaitGroup
	// var mu sync.Mutex

	// allowedCount := 0
	// rejectedCount := 0

	// waitChan:= make(chan struct{})

	// for i := 0; i < 10; i++ {
	// 	wg.Add(1)

	// 	go func(id int) {
	// 		defer wg.Done()
	// 		<- waitChan
	// 		res, err := luaScript.Run(
	// 			ctx,
	// 			redisClient.Client(),
	// 			indentityKey,
	// 			capacity,
	// 			refillTokens,
	// 			refillIntervalUs,
	// 			cost,
	// 		)

	// 		if err != nil {
	// 			log.Printf("Request %d failed: %v", id, err)
	// 			return
	// 		}

	// 		mu.Lock()
	// 		if res.Allowed {
	// 			allowedCount++
	// 		} else {
	// 			rejectedCount++
	// 		}
	// 		mu.Unlock()
	// 	}(i + 1)
	// }

	// close(waitChan) // making all the go routines start once
	// wg.Wait()

	// fmt.Println("Allowed:", allowedCount)
	// fmt.Println("Rejected:", rejectedCount)
}
