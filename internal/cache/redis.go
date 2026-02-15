package cache

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type RedisCache struct {
	client *redis.Client
	logger *zap.Logger
}

func NewRedisCache(addr string, password string, db int, logger *zap.Logger) (*RedisCache, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		PoolSize:     10,
		MinIdleConns: 5,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	logger.Info("connected to redis cache")

	return &RedisCache{
		client: client,
		logger: logger,
	}, nil
}

func (c *RedisCache) Close() error {
	return c.client.Close()
}

// Ping checks connectivity to Redis (for health checks).
func (c *RedisCache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

func (c *RedisCache) IncrementGlobalTotal(ctx context.Context) error {
	key := "global:total"
	return c.increment(ctx, key)
}

func (c *RedisCache) IncrementGlobalEventType(ctx context.Context, eventType string) error {
	key := fmt.Sprintf("global:%s", eventType)
	return c.increment(ctx, key)
}

func (c *RedisCache) IncrementUserTotal(ctx context.Context, userID string) error {
	key := fmt.Sprintf("user:%s:total", userID)
	return c.increment(ctx, key)
}

func (c *RedisCache) IncrementUserEventType(ctx context.Context, userID, eventType string) error {
	key := fmt.Sprintf("user:%s:%s", userID, eventType)
	return c.increment(ctx, key)
}

func (c *RedisCache) increment(ctx context.Context, key string) error {
	if err := c.client.Incr(ctx, key).Err(); err != nil {
		return fmt.Errorf("failed to increment key %s: %w", key, err)
	}
	return nil
}

func (c *RedisCache) GetGlobalTotal(ctx context.Context) (int64, error) {
	key := "global:total"
	return c.getInt64(ctx, key)
}

func (c *RedisCache) GetGlobalEventTypeCount(ctx context.Context, eventType string) (int64, error) {
	key := fmt.Sprintf("global:%s", eventType)
	return c.getInt64(ctx, key)
}

func (c *RedisCache) GetUserTotal(ctx context.Context, userID string) (int64, error) {
	key := fmt.Sprintf("user:%s:total", userID)
	return c.getInt64(ctx, key)
}

func (c *RedisCache) GetUserEventTypeCount(ctx context.Context, userID, eventType string) (int64, error) {
	key := fmt.Sprintf("user:%s:%s", userID, eventType)
	return c.getInt64(ctx, key)
}

func (c *RedisCache) getInt64(ctx context.Context, key string) (int64, error) {
	val, err := c.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get key %s: %w", key, err)
	}

	count, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse count for key %s: %w", key, err)
	}

	return count, nil
}

func (c *RedisCache) GetAllGlobalEventTypes(ctx context.Context) (map[string]int64, error) {
	pattern := "global:*"
	keys, err := c.client.Keys(ctx, pattern).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get keys: %w", err)
	}

	result := make(map[string]int64)
	for _, key := range keys {
		if key == "global:total" {
			continue
		}

		eventType := key[7:] // Remove "global:" prefix
		count, err := c.getInt64(ctx, key)
		if err != nil {
			c.logger.Warn("failed to get count for key", zap.String("key", key), zap.Error(err))
			continue
		}
		result[eventType] = count
	}

	return result, nil
}

func (c *RedisCache) GetAllUserEventTypes(ctx context.Context, userID string) (map[string]int64, error) {
	pattern := fmt.Sprintf("user:%s:*", userID)
	keys, err := c.client.Keys(ctx, pattern).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get keys: %w", err)
	}

	result := make(map[string]int64)
	for _, key := range keys {
		if key == fmt.Sprintf("user:%s:total", userID) {
			continue
		}

		// Extract event type from key like "user:123:click"
		prefix := fmt.Sprintf("user:%s:", userID)
		eventType := key[len(prefix):]
		count, err := c.getInt64(ctx, key)
		if err != nil {
			c.logger.Warn("failed to get count for key", zap.String("key", key), zap.Error(err))
			continue
		}
		result[eventType] = count
	}

	return result, nil
}
