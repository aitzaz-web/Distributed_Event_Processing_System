package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/cache"
	"github.com/aitzaz/distributed-event-processing/internal/config"
	"github.com/aitzaz/distributed-event-processing/internal/kafka"
	"github.com/aitzaz/distributed-event-processing/internal/metrics"
	"github.com/aitzaz/distributed-event-processing/internal/store"
)

func main() {
	// Initialize logger
	logger, err := zap.NewProduction()
	if err != nil {
		panic(fmt.Sprintf("failed to initialize logger: %v", err))
	}
	defer logger.Sync()

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("failed to load configuration", zap.Error(err))
	}

	// Initialize Postgres store
	postgresStore, err := store.NewPostgresStore(cfg.PostgresDSN(), logger)
	if err != nil {
		logger.Fatal("failed to initialize postgres store", zap.Error(err))
	}
	defer postgresStore.Close()

	// Run migrations
	ctx := context.Background()
	if err := postgresStore.Migrate(ctx); err != nil {
		logger.Fatal("failed to run migrations", zap.Error(err))
	}

	// Initialize Redis cache
	redisCache, err := cache.NewRedisCache(
		cfg.RedisAddr(),
		cfg.RedisPassword,
		cfg.RedisDB,
		logger,
	)
	if err != nil {
		logger.Fatal("failed to initialize redis cache", zap.Error(err))
	}
	defer redisCache.Close()

	// Initialize Kafka consumer (with batch settings)
	kafkaConsumer := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaTopic,
		cfg.KafkaGroupID,
		logger,
		cfg.WorkerBatchSize,
		cfg.WorkerBatchTimeout,
	)
	kafkaConsumer.SetStore(postgresStore)
	kafkaConsumer.SetCache(redisCache)
	defer kafkaConsumer.Close()

	// Optional: expose /metrics for Prometheus (worker process metrics)
	if cfg.MetricsPort != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", metrics.Handler())
		metricsSrv := &http.Server{Addr: ":" + cfg.MetricsPort, Handler: mux}
		go func() {
			logger.Info("metrics server listening", zap.String("port", cfg.MetricsPort))
			if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Warn("metrics server error", zap.Error(err))
			}
		}()
		defer func() {
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutdownCancel()
			_ = metricsSrv.Shutdown(shutdownCtx)
		}()
	}

	// Start consumer in goroutine
	consumerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		logger.Info("starting kafka consumer worker",
			zap.String("topic", cfg.KafkaTopic),
			zap.String("group_id", cfg.KafkaGroupID),
		)
		if err := kafkaConsumer.Consume(consumerCtx); err != nil && err != context.Canceled {
			logger.Error("consumer error", zap.Error(err))
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down worker")

	// Cancel consumer context
	cancel()

	// Give some time for graceful shutdown
	time.Sleep(2 * time.Second)

	logger.Info("worker exited")
}
