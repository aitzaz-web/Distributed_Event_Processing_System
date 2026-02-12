package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/cache"
	"github.com/aitzaz/distributed-event-processing/internal/models"
	"github.com/aitzaz/distributed-event-processing/internal/store"
)

type Consumer struct {
	reader *kafka.Reader
	logger *zap.Logger
	store  *store.PostgresStore
	cache  *cache.RedisCache
}

func NewConsumer(brokers []string, topic, groupID string, logger *zap.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})

	return &Consumer{
		reader: reader,
		logger: logger,
	}
}

func (c *Consumer) SetStore(store *store.PostgresStore) {
	c.store = store
}

func (c *Consumer) SetCache(cache *cache.RedisCache) {
	c.cache = cache
}

func (c *Consumer) Consume(ctx context.Context) error {
	if c.store == nil || c.cache == nil {
		return fmt.Errorf("store and cache must be set before consuming")
	}

	c.logger.Info("starting kafka consumer", zap.String("topic", c.reader.Config().Topic))

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("stopping kafka consumer")
			return ctx.Err()
		default:
			msg, err := c.reader.FetchMessage(ctx)
			if err != nil {
				if err == context.Canceled {
					return nil
				}
				c.logger.Error("failed to fetch message", zap.Error(err))
				time.Sleep(time.Second)
				continue
			}

			if err := c.processMessage(ctx, msg); err != nil {
				c.logger.Error("failed to process message",
					zap.Error(err),
					zap.Int("partition", msg.Partition),
					zap.Int64("offset", msg.Offset),
				)
				// Continue processing other messages even if one fails
				// In production, you might want to send to a dead letter queue
				continue
			}

			if err := c.reader.CommitMessages(ctx, msg); err != nil {
				c.logger.Error("failed to commit message", zap.Error(err))
			}
		}
	}
}

func (c *Consumer) processMessage(ctx context.Context, msg kafka.Message) error {
	var event models.Event
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("failed to unmarshal event: %w", err)
	}

	// Persist to Postgres
	if err := c.store.CreateEvent(ctx, &event); err != nil {
		return fmt.Errorf("failed to persist event: %w", err)
	}

	// Update Redis counters
	if err := c.cache.IncrementGlobalTotal(ctx); err != nil {
		c.logger.Warn("failed to increment global total", zap.Error(err))
	}

	if err := c.cache.IncrementGlobalEventType(ctx, event.EventType); err != nil {
		c.logger.Warn("failed to increment global event type", zap.Error(err))
	}

	if err := c.cache.IncrementUserTotal(ctx, event.UserID); err != nil {
		c.logger.Warn("failed to increment user total", zap.Error(err))
	}

	if err := c.cache.IncrementUserEventType(ctx, event.UserID, event.EventType); err != nil {
		c.logger.Warn("failed to increment user event type", zap.Error(err))
	}

	c.logger.Debug("processed event",
		zap.String("event_id", event.ID.String()),
		zap.String("user_id", event.UserID),
		zap.String("event_type", event.EventType),
	)

	return nil
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
