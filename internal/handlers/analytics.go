package handlers

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/cache"
	"github.com/aitzaz/distributed-event-processing/internal/models"
)

type AnalyticsHandler struct {
	cache  *cache.RedisCache
	logger *zap.Logger
}

func NewAnalyticsHandler(cache *cache.RedisCache, logger *zap.Logger) *AnalyticsHandler {
	return &AnalyticsHandler{
		cache:  cache,
		logger: logger,
	}
}

func (h *AnalyticsHandler) GetGlobalAnalytics(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	total, err := h.cache.GetGlobalTotal(ctx)
	if err != nil {
		h.logger.Error("failed to get global total", zap.Error(err))
		http.Error(w, "failed to fetch analytics", http.StatusInternalServerError)
		return
	}

	eventTypeCounts, err := h.cache.GetAllGlobalEventTypes(ctx)
	if err != nil {
		h.logger.Error("failed to get global event types", zap.Error(err))
		http.Error(w, "failed to fetch analytics", http.StatusInternalServerError)
		return
	}

	analytics := models.GlobalAnalytics{
		TotalEvents:    total,
		EventTypeCount: eventTypeCounts,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(analytics)
}

func (h *AnalyticsHandler) GetUserAnalytics(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	userID := chi.URLParam(r, "user_id")

	if userID == "" {
		http.Error(w, "user_id is required", http.StatusBadRequest)
		return
	}

	total, err := h.cache.GetUserTotal(ctx, userID)
	if err != nil {
		h.logger.Error("failed to get user total", zap.Error(err))
		http.Error(w, "failed to fetch analytics", http.StatusInternalServerError)
		return
	}

	eventTypeCounts, err := h.cache.GetAllUserEventTypes(ctx, userID)
	if err != nil {
		h.logger.Error("failed to get user event types", zap.Error(err))
		http.Error(w, "failed to fetch analytics", http.StatusInternalServerError)
		return
	}

	analytics := models.UserAnalytics{
		UserID:         userID,
		TotalEvents:    total,
		EventTypeCount: eventTypeCounts,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(analytics)
}

func (h *AnalyticsHandler) RegisterRoutes(r chi.Router) {
	r.Get("/analytics/global", h.GetGlobalAnalytics)
	r.Get("/analytics/user/{user_id}", h.GetUserAnalytics)
}
