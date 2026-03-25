package consumer

import "github.com/prometheus/client_golang/prometheus"

// ConsumerMetrics holds Prometheus metrics for the consumer.
type ConsumerMetrics struct {
	ProcessedTotal prometheus.Counter
	ErrorsTotal    prometheus.Counter
	DLQTotal       prometheus.Counter
	BatchSize      prometheus.Histogram
}

func NewConsumerMetrics(reg prometheus.Registerer) *ConsumerMetrics {
	processed := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_messages_processed_total",
		Help: "Total number of successfully processed messages.",
	})
	errs := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_processing_errors_total",
		Help: "Total number of processing errors.",
	})
	dlq := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_dlq_messages_total",
		Help: "Total number of messages sent to DLQ.",
	})
	batchSize := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "consumer_batch_size",
		Help:    "Size of processed batches.",
		Buckets: []float64{1, 10, 50, 100, 500, 1000, 5000, 10000},
	})
	reg.MustRegister(processed, errs, dlq, batchSize)
	return &ConsumerMetrics{ProcessedTotal: processed, ErrorsTotal: errs, DLQTotal: dlq, BatchSize: batchSize}
}
