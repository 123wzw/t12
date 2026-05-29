package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"

	"github.com/go-redis/redis/v8"
)

var (
	client     *redis.Client
	clientOnce sync.Once
)

func GetClient() *redis.Client {
	clientOnce.Do(func() {
		host := getEnv("DM_REDIS_HOST", "localhost")
		port := getEnv("DM_REDIS_PORT", "6379")

		client = redis.NewClient(&redis.Options{
			Addr: fmt.Sprintf("%s:%s", host, port),
		})

		ctx := context.Background()
		if err := client.Ping(ctx).Err(); err != nil {
			log.Fatalf("Failed to connect to Redis: %v", err)
		}
		log.Println("Connected to Redis")
	})
	return client
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func Publish(ctx context.Context, channel string, payload interface{}) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	return GetClient().Publish(ctx, channel, data).Err()
}

func Subscribe(ctx context.Context, channel string) *redis.PubSub {
	return GetClient().Subscribe(ctx, channel)
}
