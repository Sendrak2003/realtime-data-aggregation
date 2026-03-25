package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// ProducerConfig holds all configuration parameters for the Producer service.
type ProducerConfig struct {
	KafkaBrokers      []string
	KafkaTopic        string
	PartitionStrategy int
	SendMode          int // 0=sync, 1=async, 2=batch
	BatchSize         int
	BatchTimeout      time.Duration
	RetryMaxAttempts  int
	RetryInitialDelay time.Duration
	HTTPPort          int
	InitialMode       int // 0=regular, 1=peak, 2=night
	InitialRate       float64
}

func LoadProducerConfig() (*ProducerConfig, error) {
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

	return &ProducerConfig{
		KafkaBrokers:      brokers,
		KafkaTopic:        topic,
		PartitionStrategy: getEnvInt("PARTITION_STRATEGY", 0),
		SendMode:          getEnvInt("SEND_MODE", 0),
		BatchSize:         getEnvInt("BATCH_SIZE", 100),
		BatchTimeout:      time.Duration(getEnvInt("BATCH_TIMEOUT_MS", 1000)) * time.Millisecond,
		RetryMaxAttempts:  getEnvInt("RETRY_MAX_ATTEMPTS", 5),
		RetryInitialDelay: time.Duration(getEnvInt("RETRY_INITIAL_DELAY_MS", 100)) * time.Millisecond,
		HTTPPort:          getEnvInt("HTTP_PORT", 8080),
		InitialMode:       getEnvInt("INITIAL_MODE", 0),
		InitialRate:       getEnvFloat64("INITIAL_RATE", 5.0),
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

func getEnvFloat64(key string, defaultVal float64) float64 {
	if raw := os.Getenv(key); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	}
	return defaultVal
}
