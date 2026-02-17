package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/cache"
	"github.com/aitzaz/distributed-event-processing/internal/config"
	"github.com/aitzaz/distributed-event-processing/internal/handlers"
	"github.com/aitzaz/distributed-event-processing/internal/kafka"
	"github.com/aitzaz/distributed-event-processing/internal/metrics"
	"github.com/aitzaz/distributed-event-processing/internal/middleware"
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

	// Initialize Kafka router/producer(s)
	router := kafka.NewRouter(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaRoutingRules, cfg.KafkaDropEventTypes, logger, cfg.KafkaBatchSize, cfg.KafkaBatchTimeout.Milliseconds())
	defer router.Close()

	// Initialize handlers
	eventHandler := handlers.NewEventHandler(router, logger)
	analyticsHandler := handlers.NewAnalyticsHandler(redisCache, logger)
	healthHandler := handlers.NewHealthHandler(logger, redisCache, nil) // API has no Postgres

	// Setup router
	r := chi.NewRouter()

	// Middleware (metrics first so we capture all requests)
	r.Use(metrics.Middleware)
	r.Use(middleware.LoggingMiddleware(logger))
	rateLimiter := middleware.NewRateLimiter(100, time.Minute)
	r.Use(rateLimiter.Limit)

	// Routes
	r.Route("/", func(r chi.Router) {
		eventHandler.RegisterRoutes(r)
		analyticsHandler.RegisterRoutes(r)
		healthHandler.RegisterRoutes(r)
		r.Handle("/metrics", metrics.Handler())
	})

	// Create server
	srv := &http.Server{
		Addr:         fmt.Sprintf("%s:%s", cfg.ServerHost, cfg.ServerPort),
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start server in goroutine
	go func() {
		logger.Info("starting api server",
			zap.String("host", cfg.ServerHost),
			zap.String("port", cfg.ServerPort),
		)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("failed to start server", zap.Error(err))
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down server")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("server forced to shutdown", zap.Error(err))
	}

	logger.Info("server exited")
}
