package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	// Server
	ServerPort string
	ServerHost string

	// Postgres
	PostgresHost     string
	PostgresPort     string
	PostgresUser     string
	PostgresPassword string
	PostgresDB       string
	PostgresSSLMode  string

	// Redis
	RedisHost     string
	RedisPort     string
	RedisPassword string
	RedisDB       int

	// Kafka
	KafkaBrokers      []string
	KafkaTopic        string
	KafkaGroupID      string
	KafkaBatchSize    int
	KafkaBatchTimeout time.Duration

	// Routing rules: map of event_type -> kafka topic
	KafkaRoutingRules  map[string]string
	// DropEventTypes: list of event types to drop at ingest
	KafkaDropEventTypes []string

	// Worker
	WorkerBatchSize    int
	WorkerBatchTimeout time.Duration
	MetricsPort        string // port for /metrics (worker); empty = don't serve
}

func Load() (*Config, error) {
	cfg := &Config{
		ServerPort: getEnv("SERVER_PORT", "8080"),
		ServerHost: getEnv("SERVER_HOST", "0.0.0.0"),

		PostgresHost:     getEnv("POSTGRES_HOST", "localhost"),
		PostgresPort:     getEnv("POSTGRES_PORT", "5432"),
		PostgresUser:     getEnv("POSTGRES_USER", "postgres"),
		PostgresPassword: getEnv("POSTGRES_PASSWORD", "postgres"),
		PostgresDB:       getEnv("POSTGRES_DB", "events_db"),
		PostgresSSLMode:  getEnv("POSTGRES_SSLMODE", "disable"),

		RedisHost:     getEnv("REDIS_HOST", "localhost"),
		RedisPort:     getEnv("REDIS_PORT", "6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       getEnvAsInt("REDIS_DB", 0),

		KafkaBrokers:      getEnvAsSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaTopic:         getEnv("KAFKA_TOPIC", "events"),
		KafkaGroupID:       getEnv("KAFKA_GROUP_ID", "event-processor"),
		KafkaBatchSize:     getEnvAsInt("KAFKA_BATCH_SIZE", 100),
		KafkaBatchTimeout:  getEnvAsDuration("KAFKA_BATCH_TIMEOUT", 5*time.Second),
		KafkaRoutingRules:  getEnvAsMap("KAFKA_ROUTING_RULES", nil),
		KafkaDropEventTypes: getEnvAsSlice("KAFKA_DROP_EVENT_TYPES", []string{}),

		WorkerBatchSize:    getEnvAsInt("WORKER_BATCH_SIZE", 100),
		WorkerBatchTimeout: getEnvAsDuration("WORKER_BATCH_TIMEOUT", 5*time.Second),
		MetricsPort:        getEnv("METRICS_PORT", "8081"),
	}

	return cfg, nil
}

func (c *Config) PostgresDSN() string {
	return fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		c.PostgresHost,
		c.PostgresPort,
		c.PostgresUser,
		c.PostgresPassword,
		c.PostgresDB,
		c.PostgresSSLMode,
	)
}

func (c *Config) RedisAddr() string {
	return fmt.Sprintf("%s:%s", c.RedisHost, c.RedisPort)
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvAsDuration(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

func getEnvAsSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		// Simple comma-separated parsing
		var result []string
		start := 0
		for i, char := range value {
			if char == ',' {
				if i > start {
					result = append(result, value[start:i])
				}
				start = i + 1
			}
		}
		if start < len(value) {
			result = append(result, value[start:])
		}
		if len(result) > 0 {
			return result
		}
	}
	return defaultValue
}

// getEnvAsMap parses env like "click:topic_click,view:topic_view" into a map
func getEnvAsMap(key string, defaultValue map[string]string) map[string]string {
	if value := os.Getenv(key); value != "" {
		result := make(map[string]string)
		start := 0
		for i, ch := range value {
			if ch == ',' {
				if i > start {
					pair := value[start:i]
					sep := -1
					for j, c := range pair {
						if c == ':' {
							sep = j
							break
						}
					}
					if sep > -1 {
						k := pair[:sep]
						v := pair[sep+1:]
						if k != "" && v != "" {
							result[k] = v
						}
					}
				}
				start = i + 1
			}
		}
		if start < len(value) {
			pair := value[start:]
			sep := -1
			for j, c := range pair {
				if c == ':' {
					sep = j
					break
				}
			}
			if sep > -1 {
				k := pair[:sep]
				v := pair[sep+1:]
				if k != "" && v != "" {
					result[k] = v
				}
			}
		}

		if len(result) > 0 {
			return result
		}
	}
	return defaultValue
}
