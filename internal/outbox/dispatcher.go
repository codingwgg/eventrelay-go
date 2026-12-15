package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/codingwgg/eventrelay-go/internal/config"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/observability"
)

const (
	Stream = "eventrelay:events"
	Group  = "eventrelay-workers"
)

type Dispatcher struct {
	Repo    *event.Repository
	Redis   *redis.Client
	Config  config.Config
	Logger  *slog.Logger
	Metrics *observability.Metrics
}

func (d *Dispatcher) EnsureConsumerGroup(ctx context.Context) error {
	err := d.Redis.XGroupCreateMkStream(ctx, Stream, Group, "0-0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func (d *Dispatcher) Run(ctx context.Context) error {
	if err := d.EnsureConsumerGroup(ctx); err != nil {
		return err
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	cleanupTicker := time.NewTicker(time.Hour)
	defer cleanupTicker.Stop()
	for {
		if err := d.publish(ctx); err != nil && ctx.Err() == nil {
			d.Logger.Error("outbox publish loop", "error", err)
		}
		stats, err := d.Repo.Reconcile(ctx, d.Config.MaxAttempts, event.RetryDelay, d.Config.OutboxBatchSize)
		if d.Metrics != nil {
			for _, provider := range stats.DeadLetteredProviders {
				d.Metrics.DeadLetter.WithLabelValues(provider).Inc()
			}
			for i := 0; i < stats.Repaired; i++ {
				d.Metrics.IntegrityErrors.Inc()
			}
		}
		if err != nil && ctx.Err() == nil {
			d.Logger.Error("outbox reconcile", "error", err)
		}
		select {
		case <-cleanupTicker.C:
			if deleted, err := d.Repo.CleanupOutbox(ctx, d.Config.OutboxRetention); err != nil && ctx.Err() == nil {
				d.Logger.Error("outbox cleanup", "error", err)
			} else if deleted > 0 {
				d.Logger.Info("outbox cleanup", "deleted", deleted)
			}
		default:
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (d *Dispatcher) publish(ctx context.Context) error {
	items, err := d.Repo.ClaimOutbox(ctx, d.Config.OutboxBatchSize, d.Config.OutboxClaimTimeout)
	if err != nil {
		return err
	}
	if len(items) > 0 {
		if err := pauseForTest(ctx, d.Config.PublisherTestPauseAfterClaim); err != nil {
			return err
		}
	}
	for _, item := range items {
		if err := d.publishOne(ctx, item); err != nil && ctx.Err() == nil {
			d.Logger.Error("outbox publish failed", "outbox_id", item.ID, "event_id", item.EventID, "error", err)
		}
	}
	return nil
}

func (d *Dispatcher) publishOne(ctx context.Context, item event.Outbox) error {
	_, err := d.Redis.XAdd(ctx, &redis.XAddArgs{
		Stream: Stream,
		Values: map[string]interface{}{
			"outbox_id":    item.ID,
			"event_id":     item.EventID,
			"cycle_no":     item.CycleNo,
			"delivery_seq": item.DeliverySeq,
		},
		MaxLen: 100000,
		Approx: true,
	}).Result()
	if err != nil {
		if d.Metrics != nil {
			d.Metrics.OutboxPublished.WithLabelValues("redis_error").Inc()
		}
		_ = d.Repo.FailPublish(ctx, item, 5*time.Second, err.Error())
		return err
	}
	if err := pauseForTest(ctx, d.Config.PublisherTestPauseAfterXAdd); err != nil {
		return err
	}
	if err := d.Repo.FinalizePublish(ctx, item, d.Config.TransportRedelivery); err != nil {
		if errors.Is(err, event.ErrStale) {
			if d.Metrics != nil {
				d.Metrics.OutboxPublished.WithLabelValues("stale").Inc()
			}
			return nil
		}
		if errors.Is(err, event.ErrPublisherTransitionSkipped) {
			if d.Metrics != nil {
				d.Metrics.OutboxPublished.WithLabelValues("success_transition_skipped").Inc()
				d.Metrics.PublisherSkipped.Inc()
			}
			return nil
		}
		if d.Metrics != nil {
			d.Metrics.OutboxPublished.WithLabelValues("finalize_error").Inc()
		}
		return fmt.Errorf("finalize publish: %w", err)
	}
	if d.Metrics != nil {
		d.Metrics.OutboxPublished.WithLabelValues("success").Inc()
	}
	return nil
}

func pauseForTest(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
