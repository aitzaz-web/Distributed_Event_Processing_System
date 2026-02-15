package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/cache"
	"github.com/aitzaz/distributed-event-processing/internal/store"
)

type HealthHandler struct {
	logger  *zap.Logger
	redis   *cache.RedisCache   // optional: for deep health
	postgres *store.PostgresStore // optional: for deep health (e.g. worker HTTP later)
}

// NewHealthHandler creates a health handler. Pass nil for deps not used by this process.
func NewHealthHandler(logger *zap.Logger, redis *cache.RedisCache, postgres *store.PostgresStore) *HealthHandler {
	return &HealthHandler{
		logger:  logger,
		redis:   redis,
		postgres: postgres,
	}
}

// HealthCheck returns 200 if the service and its dependencies are healthy, 503 otherwise.
func (h *HealthHandler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	checks := map[string]string{}
	allOK := true

	if h.redis != nil {
		if err := h.redis.Ping(ctx); err != nil {
			checks["redis"] = "unhealthy: " + err.Error()
			allOK = false
		} else {
			checks["redis"] = "ok"
		}
	}
	if h.postgres != nil {
		if err := h.postgres.Ping(ctx); err != nil {
			checks["postgres"] = "unhealthy: " + err.Error()
			allOK = false
		} else {
			checks["postgres"] = "ok"
		}
	}

	response := map[string]interface{}{
		"status":    "healthy",
		"timestamp": time.Now().Unix(),
		"service":   "event-processing-api",
		"checks":    checks,
	}
	if !allOK {
		response["status"] = "unhealthy"
	}

	w.Header().Set("Content-Type", "application/json")
	if allOK {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(response)
}

func (h *HealthHandler) RegisterRoutes(r chi.Router) {
	r.Get("/health", h.HealthCheck)
}
