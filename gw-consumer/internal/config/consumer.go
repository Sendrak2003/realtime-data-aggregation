package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// ConsumerConfig holds all configuration parameters for the Consumer service.
type ConsumerConfig struct {
	KafkaBrokers       []string
	KafkaTopic         string
	KafkaGroupID       string
	ReadMode           int // 0=batch, 1=time, 2=hybrid
	BatchSize          int
	BatchTimeout       time.Duration
	ClickHouseDSN      string
	RetryMaxAttempts   int
	RetryInitialDelay  time.Duration
	ExactlyOnce        bool
	ManualOffsetCommit bool
	HTTPPort           int
}

func LoadConsumerConfig() (*ConsumerConfig, error) {
	_ = godotenv.Load()

	brokersRaw := os.Getenv("KAFKA_BROKERS")
	if brokersRaw == "" {
		return nil, fmt.Errorf("required environment variable KAFKA_BROKERS is not set")
	}
	brokers := splitAndTrim(brokersRaw)
	if len(brokers) == 0 {
		return nil, fmt.Errorf("KAFKA_BROKERS must contain at least one broker address")
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		return nil, fmt.Errorf("required environment variable KAFKA_TOPIC is not set")
	}

	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		return nil, fmt.Errorf("required environment variable KAFKA_GROUP_ID is not set")
	}

	dsn := os.Getenv("CLICKHOUSE_DSN")
	if dsn == "" {
		return nil, fmt.Errorf("required environment variable CLICKHOUSE_DSN is not set")
	}

	return &ConsumerConfig{
		KafkaBrokers:       brokers,
		KafkaTopic:         topic,
		KafkaGroupID:       groupID,
		ClickHouseDSN:      dsn,
		ReadMode:           getEnvInt("READ_MODE", 2),
		BatchSize:          getEnvInt("BATCH_SIZE", 1000),
		BatchTimeout:       time.Duration(getEnvInt("BATCH_TIMEOUT_MS", 5000)) * time.Millisecond,
		RetryMaxAttempts:   getEnvInt("RETRY_MAX_ATTEMPTS", 3),
		RetryInitialDelay:  time.Duration(getEnvInt("RETRY_INITIAL_DELAY_MS", 500)) * time.Millisecond,
		ExactlyOnce:        getEnvBool("EXACTLY_ONCE", false),
		ManualOffsetCommit: getEnvBool("MANUAL_OFFSET_COMMIT", true),
		HTTPPort:           getEnvInt("HTTP_PORT", 8081),
	}, nil
}

func splitAndTrim(s string) []string {
	parts := strings.Split(s, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			result = append(result, p)
		}
	}
	return result
}

func getEnvInt(key string, defaultVal int) int {
	if raw := os.Getenv(key); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			return v
		}
	}
	return defaultVal
}

func getEnvBool(key string, defaultVal bool) bool {
	switch os.Getenv(key) {
	case "true", "1", "yes":
		return true
	case "false", "0", "no":
		return false
	default:
		return defaultVal
	}
}
