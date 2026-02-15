package handlers

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/aitzaz/distributed-event-processing/internal/kafka"
	"github.com/aitzaz/distributed-event-processing/internal/metrics"
	"github.com/aitzaz/distributed-event-processing/internal/models"
)

type EventHandler struct {
	producer *kafka.Producer
	logger   *zap.Logger
}

func NewEventHandler(producer *kafka.Producer, logger *zap.Logger) *EventHandler {
	return &EventHandler{
		producer: producer,
		logger:   logger,
	}
}

func (h *EventHandler) CreateEvent(w http.ResponseWriter, r *http.Request) {
	var req models.EventRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.logger.Warn("failed to decode request", zap.Error(err))
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Validate input
	if req.UserID == "" {
		http.Error(w, "user_id is required", http.StatusBadRequest)
		return
	}
	if req.EventType == "" {
		http.Error(w, "event_type is required", http.StatusBadRequest)
		return
	}
	if req.Timestamp == 0 {
		req.Timestamp = time.Now().Unix()
	}

	// Create event
	event := &models.Event{
		ID:        uuid.New(),
		UserID:    req.UserID,
		EventType: req.EventType,
		Timestamp: req.Timestamp,
		CreatedAt: time.Now(),
	}

	// Publish to Kafka
	if err := h.producer.PublishEvent(r.Context(), event); err != nil {
		metrics.EventsIngestErrors.Inc()
		h.logger.Error("failed to publish event", zap.Error(err))
		http.Error(w, "failed to process event", http.StatusInternalServerError)
		return
	}
	metrics.EventsIngestedTotal.Inc()

	// Return 202 Accepted
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"id":        event.ID,
		"status":    "accepted",
		"message":   "event queued for processing",
	})
}

func (h *EventHandler) RegisterRoutes(r chi.Router) {
	r.Post("/event", h.CreateEvent)
}
