package producer

import "github.com/prometheus/client_golang/prometheus"

// ProducerMetrics holds Prometheus metrics for the producer.
type ProducerMetrics struct {
	SentTotal   prometheus.Counter
	ErrorsTotal prometheus.Counter
	Latency     prometheus.Histogram
}

func NewProducerMetrics(reg prometheus.Registerer) *ProducerMetrics {
	sent := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "producer_messages_sent_total",
		Help: "Total number of messages successfully sent to Kafka.",
	})
	errs := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "producer_send_errors_total",
		Help: "Total number of errors encountered while sending messages.",
	})
	latency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "producer_send_latency_seconds",
		Help:    "Latency of sending messages to Kafka.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0},
	})
	reg.MustRegister(sent, errs, latency)
	return &ProducerMetrics{SentTotal: sent, ErrorsTotal: errs, Latency: latency}
}
