package config

import (
	"testing"
	"time"
)

func TestLoadProducerConfig_MissingKafkaBrokers(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("KAFKA_TOPIC", "page_views")
	_, err := LoadProducerConfig()
	if err == nil {
		t.Fatal("expected error when KAFKA_BROKERS is missing")
	}
}

func TestLoadProducerConfig_MissingKafkaTopic(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "localhost:9092")
	t.Setenv("KAFKA_TOPIC", "")
	_, err := LoadProducerConfig()
	if err == nil {
		t.Fatal("expected error when KAFKA_TOPIC is missing")
	}
}

func TestLoadProducerConfig_Defaults(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "localhost:9092")
	t.Setenv("KAFKA_TOPIC", "page_views")
	for _, k := range []string{"PARTITION_STRATEGY", "SEND_MODE", "BATCH_SIZE", "BATCH_TIMEOUT_MS",
		"RETRY_MAX_ATTEMPTS", "RETRY_INITIAL_DELAY_MS", "HTTP_PORT", "INITIAL_MODE", "INITIAL_RATE"} {
		t.Setenv(k, "")
	}

	cfg, err := LoadProducerConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.BatchSize != 100 {
		t.Errorf("BatchSize: want 100, got %d", cfg.BatchSize)
	}
	if cfg.BatchTimeout != 1000*time.Millisecond {
		t.Errorf("BatchTimeout: want 1000ms, got %v", cfg.BatchTimeout)
	}
	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort: want 8080, got %d", cfg.HTTPPort)
	}
	if cfg.InitialRate != 5.0 {
		t.Errorf("InitialRate: want 5.0, got %f", cfg.InitialRate)
	}
}

func TestLoadProducerConfig_CustomValues(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "broker1:9092,broker2:9092")
	t.Setenv("KAFKA_TOPIC", "events")
	t.Setenv("PARTITION_STRATEGY", "1")
	t.Setenv("SEND_MODE", "2")
	t.Setenv("BATCH_SIZE", "200")
	t.Setenv("BATCH_TIMEOUT_MS", "2000")
	t.Setenv("HTTP_PORT", "9090")
	t.Setenv("INITIAL_RATE", "7.5")

	cfg, err := LoadProducerConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cfg.KafkaBrokers) != 2 {
		t.Errorf("KafkaBrokers: want 2, got %d", len(cfg.KafkaBrokers))
	}
	if cfg.PartitionStrategy != 1 {
		t.Errorf("PartitionStrategy: want 1, got %d", cfg.PartitionStrategy)
	}
	if cfg.InitialRate != 7.5 {
		t.Errorf("InitialRate: want 7.5, got %f", cfg.InitialRate)
	}
}
