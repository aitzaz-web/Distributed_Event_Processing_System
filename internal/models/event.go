package models

import (
	"time"

	"github.com/google/uuid"
)

type Event struct {
	ID        uuid.UUID `json:"id"`
	UserID    string    `json:"user_id"`
	EventType string    `json:"event_type"`
	Timestamp int64     `json:"timestamp"`
	CreatedAt time.Time `json:"created_at"`
}

type EventRequest struct {
	UserID    string `json:"user_id"`
	EventType string `json:"event_type"`
	Timestamp int64  `json:"timestamp"`
}

type GlobalAnalytics struct {
	TotalEvents    int64            `json:"total_events"`
	EventTypeCount map[string]int64 `json:"event_type_counts"`
}

type UserAnalytics struct {
	UserID         string           `json:"user_id"`
	TotalEvents    int64            `json:"total_events"`
	EventTypeCount map[string]int64 `json:"event_type_counts"`
}
