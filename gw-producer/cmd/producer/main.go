// @title           Producer API
// @version         1.0
// @description     Event generator service for realtime-data-aggregation.
// @host            localhost:8080
// @BasePath        /

package main

import (
	"context"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gw-producer/internal/config"
	"gw-producer/internal/model"
	"gw-producer/internal/producer"

	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	cfg, err := config.LoadProducerConfig()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}
	slog.Info("configuration loaded", "brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic)

	reg := prometheus.NewRegistry()
	metrics := producer.NewProducerMetrics(reg)

	gen := producer.NewEventGenerator()
	gen.SetMode(producer.GenerationMode(cfg.InitialMode))
	gen.SetRate(cfg.InitialRate)

	var part producer.Partitioner
	switch producer.PartitionStrategy(cfg.PartitionStrategy) {
	case producer.StrategyRoundRobin:
		part = producer.NewRoundRobinPartitioner()
	case producer.StrategyRandom:
		part = producer.NewRandomPartitioner()
	default:
		part = producer.NewKeyPartitioner()
	}

	sender := producer.NewKafkaSender(producer.KafkaSenderConfig{
		Brokers:       cfg.KafkaBrokers,
		Topic:         cfg.KafkaTopic,
		Partitioner:   part,
		NumPartitions: 1,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	apiServer := producer.NewAPIServer(cfg.HTTPPort, gen, metrics, reg)
	wg.Add(1)
	go func() {
		defer wg.Done()
		slog.Info("starting HTTP API server", "port", cfg.HTTPPort)
		if err := apiServer.Start(); err != nil {
			slog.Info("HTTP server stopped", "reason", err.Error())
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		runGenerationLoop(ctx, cfg, gen, sender, metrics)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	sig := <-sigCh
	slog.Info("received shutdown signal", "signal", sig.String())

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := apiServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server shutdown error", "error", err)
	}

	wg.Wait()

	if err := sender.Close(); err != nil {
		slog.Error("sender close error", "error", err)
	}
	slog.Info("producer shut down gracefully")
}

func runGenerationLoop(ctx context.Context, cfg *config.ProducerConfig, gen *producer.EventGenerator, sender producer.Sender, metrics *producer.ProducerMetrics) {
	const sendModeBatch = 2
	if cfg.SendMode == sendModeBatch {
		runBatchLoop(ctx, cfg, gen, sender, metrics)
	} else {
		runTickerLoop(ctx, cfg, gen, sender, metrics)
	}
}

func runTickerLoop(ctx context.Context, cfg *config.ProducerConfig, gen *producer.EventGenerator, sender producer.Sender, metrics *producer.ProducerMetrics) {
	isAsync := cfg.SendMode == 1
	for {
		if ctx.Err() != nil {
			return
		}
		mode := gen.GetMode()
		rate := gen.GetRate()
		switch mode {
		case producer.ModePeak:
			burstSize := 100 + rand.Intn(901)
			slog.Info("peak burst", "size", burstSize)
			for range burstSize {
				if ctx.Err() != nil {
					return
				}
				sendOne(ctx, gen, sender, metrics, isAsync)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		case producer.ModeNight:
			sendOne(ctx, gen, sender, metrics, isAsync)
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Second):
			}
		default:
			if rate <= 0 {
				rate = 1.0
			}
			ticker := time.NewTicker(time.Duration(float64(time.Second) / rate))
			for {
				select {
				case <-ctx.Done():
					ticker.Stop()
					return
				case <-ticker.C:
					if gen.GetMode() != producer.ModeRegular || gen.GetRate() != rate {
						ticker.Stop()
						goto nextIteration
					}
					sendOne(ctx, gen, sender, metrics, isAsync)
				}
			}
		nextIteration:
		}
	}
}

func runBatchLoop(ctx context.Context, cfg *config.ProducerConfig, gen *producer.EventGenerator, sender producer.Sender, metrics *producer.ProducerMetrics) {
	batch := make([]model.PageViewEvent, 0, cfg.BatchSize)
	ticker := time.NewTicker(cfg.BatchTimeout)
	defer ticker.Stop()

	flush := func(b []model.PageViewEvent) {
		if len(b) == 0 {
			return
		}
		flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		start := time.Now()
		if err := sender.SendBatch(flushCtx, b); err != nil {
			slog.Error("batch send error", "error", err, "size", len(b))
			metrics.ErrorsTotal.Add(float64(len(b)))
		} else {
			metrics.SentTotal.Add(float64(len(b)))
			metrics.Latency.Observe(time.Since(start).Seconds())
		}
	}

	for {
		select {
		case <-ctx.Done():
			flush(batch)
			return
		case <-ticker.C:
			if len(batch) > 0 {
				flush(batch)
				batch = batch[:0]
			}
		default:
			batch = append(batch, gen.Generate())
			if len(batch) >= cfg.BatchSize {
				flush(batch)
				batch = batch[:0]
				ticker.Reset(cfg.BatchTimeout)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func sendOne(ctx context.Context, gen *producer.EventGenerator, sender producer.Sender, metrics *producer.ProducerMetrics, async bool) {
	event := gen.Generate()
	start := time.Now()
	if async {
		sender.SendAsync(ctx, event, func(err error) {
			if err != nil {
				slog.Error("async send error", "error", err)
				metrics.ErrorsTotal.Inc()
			} else {
				metrics.SentTotal.Inc()
				metrics.Latency.Observe(time.Since(start).Seconds())
			}
		})
	} else {
		if err := sender.SendSync(ctx, event); err != nil {
			if ctx.Err() == nil {
				slog.Error("sync send error", "error", err)
			}
			metrics.ErrorsTotal.Inc()
		} else {
			metrics.SentTotal.Inc()
			metrics.Latency.Observe(time.Since(start).Seconds())
		}
	}
}
