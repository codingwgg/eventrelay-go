package observability

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	WebhookRequests  *prometheus.CounterVec
	Duplicates       *prometheus.CounterVec
	Conflicts        *prometheus.CounterVec
	SignatureFailure *prometheus.CounterVec
	Processed        *prometheus.CounterVec
	DeadLetter       *prometheus.CounterVec
	Replayed         *prometheus.CounterVec
	Attempts         *prometheus.CounterVec
	AttemptDuration  *prometheus.HistogramVec
	OutboxPublished  *prometheus.CounterVec
	StaleDelivery    prometheus.Counter
	IntegrityErrors  prometheus.Counter
	PublisherSkipped prometheus.Counter
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		WebhookRequests:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_webhook_requests_total", Help: "Webhook requests received."}, []string{"provider", "outcome"}),
		Duplicates:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_webhook_duplicates_total", Help: "Duplicate webhook deliveries."}, []string{"provider"}),
		Conflicts:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_webhook_conflicts_total", Help: "Webhook payload conflicts."}, []string{"provider"}),
		SignatureFailure: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_signature_failures_total", Help: "Signature verification failures."}, []string{"provider"}),
		Processed:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_events_processed_total", Help: "Events transitioned to processed."}, []string{"provider"}),
		DeadLetter:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_events_dead_letter_total", Help: "Events transitioned to dead letter."}, []string{"provider"}),
		Replayed:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_events_replayed_total", Help: "Events replayed."}, []string{"provider"}),
		Attempts:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_attempts_total", Help: "Downstream attempts by outcome."}, []string{"outcome"}),
		AttemptDuration:  prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "eventrelay_attempt_duration_seconds", Help: "Downstream attempt duration."}, []string{"outcome"}),
		OutboxPublished:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "eventrelay_outbox_publish_total", Help: "Outbox publish attempts by outcome."}, []string{"outcome"}),
		StaleDelivery:    prometheus.NewCounter(prometheus.CounterOpts{Name: "eventrelay_stale_delivery_total", Help: "Redis deliveries rejected as stale."}),
		IntegrityErrors:  prometheus.NewCounter(prometheus.CounterOpts{Name: "eventrelay_integrity_errors_total", Help: "Event integrity errors."}),
		PublisherSkipped: prometheus.NewCounter(prometheus.CounterOpts{Name: "eventrelay_publisher_event_transition_skipped_total", Help: "Publisher event transition updates skipped by fencing."}),
	}
	for _, collector := range []prometheus.Collector{m.WebhookRequests, m.Duplicates, m.Conflicts, m.SignatureFailure, m.Processed, m.DeadLetter, m.Replayed, m.Attempts, m.AttemptDuration, m.OutboxPublished, m.StaleDelivery, m.IntegrityErrors, m.PublisherSkipped} {
		_ = reg.Register(collector)
	}
	return m
}

// StartMetricsServer exposes a process-local registry. API, Dispatcher and
// Worker metrics are intentionally scraped from their own process endpoints.
func StartMetricsServer(ctx context.Context, addr string, reg prometheus.Gatherer, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) && ctx.Err() == nil {
			logger.Error("metrics server", "addr", addr, "error", err)
		}
	}()
}
