// @title           Consumer API
// @version         1.0
// @description     Aggregating consumer service for realtime-data-aggregation.
// @host            localhost:8081
// @BasePath        /

package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	_ "gw-consumer/docs/consumer"
	"gw-consumer/internal/config"
	"gw-consumer/internal/consumer"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
	httpSwagger "github.com/swaggo/http-swagger"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	cfg, err := config.LoadConsumerConfig()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}
	slog.Info("configuration loaded", "brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic)

	opts, err := clickhouse.ParseDSN(cfg.ClickHouseDSN)
	if err != nil {
		slog.Error("failed to parse ClickHouse DSN", "error", err)
		os.Exit(1)
	}
	conn, err := clickhouse.Open(opts)
	if err != nil {
		slog.Error("failed to connect to ClickHouse", "error", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := consumer.ApplyMigrations(ctx, conn); err != nil {
		slog.Error("failed to apply migrations", "error", err)
		os.Exit(1)
	}
	slog.Info("migrations applied")

	reg := prometheus.NewRegistry()
	metrics := consumer.NewConsumerMetrics(reg)

	reader := consumer.NewKafkaReader(
		kafka.ReaderConfig{
			Brokers:     cfg.KafkaBrokers,
			Topic:       cfg.KafkaTopic,
			GroupID:     cfg.KafkaGroupID,
			MinBytes:    1,
			MaxBytes:    10e6,
			StartOffset: kafka.FirstOffset,
		},
		consumer.ReadMode(cfg.ReadMode),
		cfg.BatchSize,
		cfg.BatchTimeout,
	)

	processor := consumer.NewEventProcessor()
	writer := consumer.NewClickHouseWriter(conn)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", handleHealth)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/swagger/", httpSwagger.WrapHandler)
	httpServer := &http.Server{Addr: fmt.Sprintf(":%d", cfg.HTTPPort), Handler: mux}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		slog.Info("starting HTTP server", "port", cfg.HTTPPort)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server error", "error", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		runProcessingLoop(ctx, cfg, reader, processor, writer, metrics)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	sig := <-sigCh
	slog.Info("received shutdown signal", "signal", sig.String())

	cancel()
	wg.Wait()

	if err := reader.Close(); err != nil {
		slog.Error("reader close error", "error", err)
	}
	if err := writer.Close(); err != nil {
		slog.Error("writer close error", "error", err)
	}
	if err := conn.Close(); err != nil {
		slog.Error("clickhouse close error", "error", err)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server shutdown error", "error", err)
	}

	slog.Info("consumer shut down gracefully")
}

// handleHealth godoc
// @Summary     Health check
// @Tags        system
// @Produce     json
// @Success     200 {object} map[string]string
// @Router      /health [get]
func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status":"ok"}`))
}

func runProcessingLoop(
	ctx context.Context,
	cfg *config.ConsumerConfig,
	reader consumer.Reader,
	processor consumer.Processor,
	writer consumer.Writer,
	metrics *consumer.ConsumerMetrics,
) {
	for {
		if ctx.Err() != nil {
			return
		}
		msgs, err := reader.ReadBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("read batch error", "error", err)
			continue
		}
		if len(msgs) == 0 {
			continue
		}

		valid, invalid := processor.ProcessBatch(ctx, msgs)

		if len(valid) > 0 {
			if err := writer.WriteRaw(ctx, valid); err != nil {
				slog.Error("write raw error", "error", err)
			}
		}
		if len(invalid) > 0 {
			if err := writer.WriteDLQ(ctx, invalid); err != nil {
				slog.Error("write dlq error", "error", err)
			}
		}

		// At-least-once: commit after successful write
		if cfg.ManualOffsetCommit {
			if err := reader.CommitMessages(ctx, msgs...); err != nil {
				if ctx.Err() == nil {
					slog.Error("commit messages error", "error", err)
				}
			}
		}

		metrics.ProcessedTotal.Add(float64(len(valid)))
		metrics.ErrorsTotal.Add(float64(len(invalid)))
		metrics.DLQTotal.Add(float64(len(invalid)))
		metrics.BatchSize.Observe(float64(len(msgs)))

		slog.Debug("batch processed", "total", len(msgs), "valid", len(valid), "invalid", len(invalid))
	}
}
