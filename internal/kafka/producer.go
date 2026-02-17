package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/models"
	"github.com/aitzaz/distributed-event-processing/internal/pkg/retry"
)

type Producer struct {
	writer *kafka.Writer
	logger *zap.Logger
	topic  string
}

func NewProducer(brokers []string, topic string, logger *zap.Logger, batchSize int, batchTimeoutMillis int64) *Producer {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    batchSize,
		BatchTimeout: time.Duration(batchTimeoutMillis) * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}

	return &Producer{
		writer: writer,
		logger: logger,
		topic:  topic,
	}
}

func (p *Producer) PublishEvent(ctx context.Context, event *models.Event) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(event.UserID),
		Value: data,
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "timestamp", Value: []byte(fmt.Sprintf("%d", event.Timestamp))},
		},
	}

	cfg := retry.DefaultConfig()
	cfg.MaxAttempts = 4
	if err := retry.Do(ctx, cfg, func() error {
		return p.writer.WriteMessages(ctx, message)
	}); err != nil {
		return fmt.Errorf("failed to write message to kafka: %w", err)
	}

	p.logger.Debug("published event to kafka",
		zap.String("event_id", event.ID.String()),
		zap.String("user_id", event.UserID),
		zap.String("event_type", event.EventType),
	)

	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
