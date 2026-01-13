package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	EventsIngested = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulsestream_events_ingested_total",
			Help: "Total number of events ingested via HTTP /ingest endpoint",
		},
		[]string{"match_id"},
	)

	EventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulsestream_events_processed_total",
			Help: "Total number of events processed by the pipeline",
		},
		[]string{"match_id"},
	)

	EventsDelivered = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulsestream_events_delivered_total",
			Help: "Total number of events delivered to gRPC subscribers",
		},
		[]string{"match_id"},
	)

	DroppedSubscribers = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "pulsestream_dropped_subscribers_total",
			Help: "Total number of subscribers dropped due to slow consumption (back-pressure)",
		},
	)

	PipelineLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "pulsestream_pipeline_latency_seconds",
			Help:    "Latency from event ingestion to delivery (seconds)",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"match_id"},
	)

	IngestBatchSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "pulsestream_ingest_batch_size",
			Help:    "Size of ingested event batches",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
		},
	)

	ActiveWorkers = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "pulsestream_active_workers",
			Help: "Current number of active match workers",
		},
	)

	ActiveSubscribers = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "pulsestream_active_subscribers",
			Help: "Current number of active gRPC subscribers",
		},
	)

	StorageErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulsestream_storage_errors_total",
			Help: "Total number of storage operation errors",
		},
		[]string{"operation", "match_id"},
	)

	HTTPRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulsestream_http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"method", "endpoint", "status"},
	)

	HTTPRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "pulsestream_http_request_duration_seconds",
			Help:    "HTTP request duration in seconds",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"method", "endpoint"},
	)

	EventsDroppedAtIngest = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulsestream_events_dropped_at_ingest_total",
			Help: "Total number of events dropped due to full ingest channel",
		},
		[]string{"match_id"},
	)
)
