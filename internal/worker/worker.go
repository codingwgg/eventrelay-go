package worker

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/codingwgg/eventrelay-go/internal/config"
	"github.com/codingwgg/eventrelay-go/internal/downstream"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/observability"
	"github.com/codingwgg/eventrelay-go/internal/outbox"
)

type Worker struct {
	Repo       *event.Repository
	Redis      *redis.Client
	Downstream *downstream.Client
	Config     config.Config
	Logger     *slog.Logger
	ID         string
	Metrics    *observability.Metrics
}

func (w *Worker) EnsureConsumerGroup(ctx context.Context) error {
	err := w.Redis.XGroupCreateMkStream(ctx, outbox.Stream, outbox.Group, "0-0").Err()
	if err != nil && !containsBusyGroup(err) {
		return err
	}
	return nil
}

func containsBusyGroup(err error) bool {
	return err != nil && len(err.Error()) >= 9 && (err.Error()[0:9] == "BUSYGROUP" || contains(err.Error(), "BUSYGROUP"))
}
func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func (w *Worker) Run(ctx context.Context) error {
	if w.ID == "" {
		w.ID = "worker-" + uuid.NewString()
	}
	if err := w.EnsureConsumerGroup(ctx); err != nil {
		return err
	}
	sem := make(chan struct{}, w.Config.WorkerConcurrency)
	var wg sync.WaitGroup
	reclaimTicker := time.NewTicker(5 * time.Second)
	defer reclaimTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil
		case <-reclaimTicker.C:
			w.reclaim(ctx, sem, &wg)
		default:
		}
		msgs, err := w.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{Group: outbox.Group, Consumer: w.ID, Streams: []string{outbox.Stream, ">"}, Count: int64(w.Config.WorkerConcurrency), Block: time.Second, NoAck: false}).Result()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return nil
			}
			w.Logger.Warn("redis read", "error", err)
			select {
			case <-ctx.Done():
				wg.Wait()
				return nil
			case <-time.After(time.Second):
				continue
			}
		}
		for _, stream := range msgs {
			for _, msg := range stream.Messages {
				select {
				case sem <- struct{}{}:
					wg.Add(1)
					go func(m redis.XMessage) { defer wg.Done(); defer func() { <-sem }(); w.handle(ctx, m) }(msg)
				case <-ctx.Done():
					wg.Wait()
					return nil
				}
			}
		}
	}
}

func (w *Worker) reclaim(ctx context.Context, sem chan struct{}, wg *sync.WaitGroup) {
	cmd := w.Redis.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: outbox.Stream, Group: outbox.Group, Consumer: w.ID, MinIdle: w.Config.ProcessingLease, Start: "0-0", Count: int64(w.Config.WorkerConcurrency)})
	msgs, _, err := cmd.Result()
	if err != nil {
		if ctx.Err() == nil {
			w.Logger.Warn("redis auto-claim", "error", err)
		}
		return
	}
	for _, m := range msgs {
		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go func(msg redis.XMessage) { defer wg.Done(); defer func() { <-sem }(); w.handle(ctx, msg) }(m)
		case <-ctx.Done():
			return
		}
	}
}

func (w *Worker) handle(ctx context.Context, msg redis.XMessage) {
	delivery, err := parseMessage(msg)
	if err != nil {
		if w.Metrics != nil {
			w.Metrics.IntegrityErrors.Inc()
		}
		w.Logger.Error("invalid redis message", "message_id", msg.ID, "error", err)
		// A malformed transport message cannot become valid on redelivery. ACK it
		// so one poison message cannot permanently occupy the consumer PEL.
		_ = w.Redis.XAck(context.Background(), outbox.Stream, outbox.Group, msg.ID).Err()
		return
	}
	e, attempt, claimed, err := w.Repo.Claim(ctx, delivery, w.ID, w.Config.ProcessingLease)
	if err != nil {
		w.Logger.Error("claim event", "event_id", delivery.EventID, "error", err)
		return
	}
	if !claimed {
		if w.Metrics != nil {
			w.Metrics.StaleDelivery.Inc()
		}
		_ = w.Redis.XAck(ctx, outbox.Stream, outbox.Group, msg.ID).Err()
		return
	}
	started := time.Now()
	result := w.Downstream.Send(ctx, e, attempt)
	if ctx.Err() != nil {
		class := "shutdown"
		message := ctx.Err().Error()
		result.Outcome = "abandoned"
		result.ErrorClass = &class
		result.ErrorMessage = &message
	}
	duration := time.Since(started)
	if w.Metrics != nil {
		w.Metrics.Attempts.WithLabelValues(result.Outcome).Inc()
		w.Metrics.AttemptDuration.WithLabelValues(result.Outcome).Observe(duration.Seconds())
	}
	persistCtx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		persistCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	completion := event.Completion{EventID: e.ID, Token: *e.ProcessingToken, AttemptNo: attempt.AttemptNo, Outcome: result.Outcome, HTTPStatus: result.HTTPStatus, ErrorClass: result.ErrorClass, ErrorMessage: result.ErrorMessage, Duration: duration, MaxAttempts: w.Config.MaxAttempts, RetryDelay: retryDelay(attempt.AttemptNo, result.RetryAfter)}
	if err := w.Repo.Complete(persistCtx, completion); err != nil {
		if err == event.ErrStale {
			if w.Metrics != nil {
				w.Metrics.StaleDelivery.Inc()
			}
			_ = w.Redis.XAck(context.Background(), outbox.Stream, outbox.Group, msg.ID).Err()
			w.Logger.Warn("stale worker result", "event_id", e.ID)
		} else {
			w.Logger.Error("complete attempt", "event_id", e.ID, "error", err)
			return
		}
	} else if w.Metrics != nil {
		if result.Outcome == "success" {
			w.Metrics.Processed.WithLabelValues(e.Provider).Inc()
		}
		if result.Outcome == "permanent_failure" || attempt.AttemptNo >= w.Config.MaxAttempts {
			w.Metrics.DeadLetter.WithLabelValues(e.Provider).Inc()
		}
	}
	_ = w.Redis.XAck(context.Background(), outbox.Stream, outbox.Group, msg.ID).Err()
}

func parseMessage(m redis.XMessage) (event.DeliveryMessage, error) {
	get := func(k string) (string, error) {
		v, ok := m.Values[k]
		if !ok {
			return "", fmt.Errorf("missing %s", k)
		}
		return fmt.Sprint(v), nil
	}
	oid, err := get("outbox_id")
	if err != nil {
		return event.DeliveryMessage{}, err
	}
	eid, err := get("event_id")
	if err != nil {
		return event.DeliveryMessage{}, err
	}
	cs, err := get("cycle_no")
	if err != nil {
		return event.DeliveryMessage{}, err
	}
	ds, err := get("delivery_seq")
	if err != nil {
		return event.DeliveryMessage{}, err
	}
	if oid == "" || eid == "" {
		return event.DeliveryMessage{}, fmt.Errorf("empty delivery identifiers")
	}
	cycle, e1 := strconv.Atoi(cs)
	seq, e2 := strconv.Atoi(ds)
	if e1 != nil || e2 != nil || cycle < 1 || seq < 1 {
		return event.DeliveryMessage{}, fmt.Errorf("invalid cycle or delivery sequence")
	}
	return event.DeliveryMessage{OutboxID: oid, EventID: eid, CycleNo: cycle, DeliverySeq: seq}, nil
}

func retryDelay(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 && retryAfter <= 15*time.Minute {
		return retryAfter
	}
	return event.RetryDelay(attempt)
}
