package kafka

import (
    "context"
    "sync"

    "go.uber.org/zap"

    "github.com/aitzaz/distributed-event-processing/internal/models"
)

type Router struct {
    brokers      []string
    defaultTopic string
    logger       *zap.Logger
    producers    map[string]*Producer
    mu           sync.Mutex
    routing      map[string]string
    dropSet      map[string]struct{}
    batchSize    int
    batchTimeout int64 // milliseconds
}

func NewRouter(brokers []string, defaultTopic string, routing map[string]string, drops []string, logger *zap.Logger, batchSize int, batchTimeoutMillis int64) *Router {
    r := &Router{
        brokers:      brokers,
        defaultTopic: defaultTopic,
        logger:       logger,
        producers:    make(map[string]*Producer),
        routing:      routing,
        dropSet:      make(map[string]struct{}),
        batchSize:    batchSize,
        batchTimeout: batchTimeoutMillis,
    }

    // initialize default producer
    defaultProd := NewProducer(brokers, defaultTopic, logger, batchSize, batchTimeoutMillis)
    r.producers[defaultTopic] = defaultProd

    for _, d := range drops {
        if d != "" {
            r.dropSet[d] = struct{}{}
        }
    }

    return r
}

func (r *Router) Close() {
    r.mu.Lock()
    defer r.mu.Unlock()
    for _, p := range r.producers {
        _ = p.Close()
    }
}

func (r *Router) PublishEvent(ctx context.Context, event *models.Event) error {
    // Drop check
    if _, ok := r.dropSet[event.EventType]; ok {
        r.logger.Debug("dropping event due to config", zap.String("event_type", event.EventType), zap.String("event_id", event.ID.String()))
        return nil
    }

    target := r.defaultTopic
    if r.routing != nil {
        if t, ok := r.routing[event.EventType]; ok && t != "" {
            target = t
        }
    }

    r.mu.Lock()
    prod, ok := r.producers[target]
    r.mu.Unlock()

    if !ok {
        // create producer for topic
        prod = NewProducer(r.brokers, target, r.logger, r.batchSize, r.batchTimeout)
        r.mu.Lock()
        r.producers[target] = prod
        r.mu.Unlock()
    }

    return prod.PublishEvent(ctx, event)
}
