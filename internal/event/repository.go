package event

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
)

var (
	ErrNotFound                   = errors.New("event not found")
	ErrConflict                   = errors.New("event conflict")
	ErrStale                      = errors.New("stale ownership or delivery")
	ErrPublisherTransitionSkipped = errors.New("publisher event transition skipped")
)

type Repository struct{ DB *sql.DB }

func NewRepository(db *sql.DB) *Repository { return &Repository{DB: db} }

func (r *Repository) Ping(ctx context.Context) error { return r.DB.PingContext(ctx) }

type IngestResult struct {
	Event     Event
	Duplicate bool
	Conflict  bool
}

func (r *Repository) Ingest(ctx context.Context, provider string, incoming IncomingEvent) (IngestResult, error) {
	if provider == "" || incoming.ExternalEventID == "" || incoming.EventType == "" || len(incoming.RawPayload) == 0 || !json.Valid(incoming.RawPayload) {
		return IngestResult{}, fmt.Errorf("invalid event")
	}
	hash := sha256.Sum256(incoming.RawPayload)
	hashHex := hex.EncodeToString(hash[:])
	now := time.Now().UTC()
	eventID := uuid.NewString()
	outboxID := uuid.NewString()
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return IngestResult{}, err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO webhook_events
		(id, provider, external_event_id, event_type, occurred_at, raw_payload, payload_json,
		 payload_sha256, status, cycle_no, delivery_seq, active_outbox_id, attempt_count,
		 replay_count, received_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1, ?, 0, 0, ?, ?)`,
		eventID, []byte(provider), []byte(incoming.ExternalEventID), incoming.EventType, incoming.OccurredAt,
		incoming.RawPayload, incoming.RawPayload, hashHex, StatusReceived, outboxID, now, now)
	if err != nil {
		_ = tx.Rollback()
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			existing, loadErr := r.GetByProviderExternal(ctx, provider, incoming.ExternalEventID)
			if loadErr != nil {
				return IngestResult{}, loadErr
			}
			if existing.PayloadSHA256 != hashHex {
				if conflictErr := r.RecordConflict(ctx, existing.ID, hashHex, len(incoming.RawPayload)); conflictErr != nil {
					return IngestResult{}, conflictErr
				}
				return IngestResult{Event: existing, Conflict: true}, nil
			}
			return IngestResult{Event: existing, Duplicate: true}, nil
		}
		return IngestResult{}, err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO outbox_messages
		(id, event_id, cycle_no, delivery_seq, available_at, next_publish_at, created_at)
		VALUES (?, ?, 1, 1, ?, ?, ?)`, outboxID, eventID, now, now, now)
	if err != nil {
		_ = tx.Rollback()
		return IngestResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return IngestResult{}, err
	}
	created, err := r.Get(ctx, eventID)
	if err != nil {
		return IngestResult{}, err
	}
	return IngestResult{Event: created}, nil
}

func (r *Repository) GetByProviderExternal(ctx context.Context, provider, externalID string) (Event, error) {
	row := r.DB.QueryRowContext(ctx, eventSelect+` WHERE provider = ? AND external_event_id = ?`, []byte(provider), []byte(externalID))
	return scanEvent(row)
}

func (r *Repository) Get(ctx context.Context, id string) (Event, error) {
	row := r.DB.QueryRowContext(ctx, eventSelect+` WHERE id = ?`, id)
	return scanEvent(row)
}

type EventDetails struct {
	Event     Event
	Attempts  []Attempt
	Replays   []Replay
	Conflicts []Conflict
}

func (r *Repository) Details(ctx context.Context, id string) (EventDetails, error) {
	e, err := r.Get(ctx, id)
	if err != nil {
		return EventDetails{}, err
	}
	d := EventDetails{Event: e}
	rows, err := r.DB.QueryContext(ctx, `SELECT id,event_id,cycle_no,attempt_no,started_at,completed_at,outcome,http_status,error_class,error_message,duration_ms FROM webhook_attempts WHERE event_id=? ORDER BY cycle_no,attempt_no`, id)
	if err != nil {
		return EventDetails{}, err
	}
	for rows.Next() {
		var a Attempt
		var completed sql.NullTime
		var httpStatus sql.NullInt64
		var cls, msg sql.NullString
		var duration sql.NullInt64
		if err := rows.Scan(&a.ID, &a.EventID, &a.CycleNo, &a.AttemptNo, &a.StartedAt, &completed, &a.Outcome, &httpStatus, &cls, &msg, &duration); err != nil {
			rows.Close()
			return EventDetails{}, err
		}
		if completed.Valid {
			a.CompletedAt = &completed.Time
		}
		if httpStatus.Valid {
			v := int(httpStatus.Int64)
			a.HTTPStatus = &v
		}
		if cls.Valid {
			a.ErrorClass = &cls.String
		}
		if msg.Valid {
			a.ErrorMessage = &msg.String
		}
		if duration.Valid {
			v := duration.Int64
			a.DurationMS = &v
		}
		d.Attempts = append(d.Attempts, a)
	}
	rows.Close()
	rows, err = r.DB.QueryContext(ctx, `SELECT id,event_id,from_cycle,to_cycle,reason,actor_type,actor_fingerprint,created_at FROM event_replays WHERE event_id=? ORDER BY created_at`, id)
	if err != nil {
		return EventDetails{}, err
	}
	for rows.Next() {
		var v Replay
		if err := rows.Scan(&v.ID, &v.EventID, &v.FromCycle, &v.ToCycle, &v.Reason, &v.ActorType, &v.ActorFingerprint, &v.CreatedAt); err != nil {
			rows.Close()
			return EventDetails{}, err
		}
		d.Replays = append(d.Replays, v)
	}
	rows.Close()
	rows, err = r.DB.QueryContext(ctx, `SELECT id,event_id,observed_payload_sha256,payload_size,first_seen_at,last_seen_at,occurrence_count FROM webhook_conflicts WHERE event_id=? ORDER BY last_seen_at`, id)
	if err != nil {
		return EventDetails{}, err
	}
	for rows.Next() {
		var v Conflict
		if err := rows.Scan(&v.ID, &v.EventID, &v.ObservedPayloadSHA256, &v.PayloadSize, &v.FirstSeenAt, &v.LastSeenAt, &v.OccurrenceCount); err != nil {
			rows.Close()
			return EventDetails{}, err
		}
		d.Conflicts = append(d.Conflicts, v)
	}
	rows.Close()
	return d, nil
}

type ListFilter struct {
	Status, Provider, EventType string
	Limit                       int
	Cursor                      string
}

func (r *Repository) List(ctx context.Context, f ListFilter) ([]Event, string, error) {
	if f.Limit <= 0 || f.Limit > 100 {
		f.Limit = 50
	}
	query := eventSelect + ` WHERE 1=1`
	args := []any{}
	if f.Status != "" {
		query += ` AND status = ?`
		args = append(args, f.Status)
	}
	if f.Provider != "" {
		query += ` AND provider = ?`
		args = append(args, []byte(f.Provider))
	}
	if f.EventType != "" {
		query += ` AND event_type = ?`
		args = append(args, f.EventType)
	}
	if f.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(f.Cursor)
		if err != nil {
			return nil, "", fmt.Errorf("invalid cursor")
		}
		parts := strings.SplitN(string(raw), "|", 2)
		if len(parts) != 2 {
			return nil, "", fmt.Errorf("invalid cursor")
		}
		t, err := time.Parse(time.RFC3339Nano, parts[0])
		if err != nil {
			return nil, "", fmt.Errorf("invalid cursor")
		}
		query += ` AND (received_at < ? OR (received_at = ? AND id < ?))`
		args = append(args, t, t, parts[1])
	}
	query += ` ORDER BY received_at DESC, id DESC LIMIT ?`
	args = append(args, f.Limit+1)
	rows, err := r.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, "", err
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	var next string
	if len(events) > f.Limit {
		last := events[f.Limit-1]
		next = base64.RawURLEncoding.EncodeToString([]byte(last.ReceivedAt.Format(time.RFC3339Nano) + "|" + last.ID))
		events = events[:f.Limit]
	}
	return events, next, nil
}

func (r *Repository) RecordConflict(ctx context.Context, eventID, hash string, size int) error {
	now := time.Now().UTC()
	_, err := r.DB.ExecContext(ctx, `INSERT INTO webhook_conflicts (id,event_id,observed_payload_sha256,payload_size,first_seen_at,last_seen_at,occurrence_count) VALUES (?,?,?,?,?,?,1) ON DUPLICATE KEY UPDATE last_seen_at=VALUES(last_seen_at), occurrence_count=occurrence_count+1`, uuid.NewString(), eventID, hash, size, now, now)
	return err
}

func (r *Repository) Replay(ctx context.Context, id, reason, actorType, fingerprint string) (Event, error) {
	if strings.TrimSpace(reason) == "" {
		return Event{}, fmt.Errorf("reason is required")
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, err
	}
	defer tx.Rollback()
	e, err := scanEvent(tx.QueryRowContext(ctx, eventSelect+` WHERE id=? FOR UPDATE`, id))
	if err != nil {
		return Event{}, err
	}
	if e.Status != StatusDeadLetter {
		return Event{}, ErrConflict
	}
	now := time.Now().UTC()
	newCycle := e.CycleNo + 1
	outboxID := uuid.NewString()
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox_messages (id,event_id,cycle_no,delivery_seq,available_at,next_publish_at,created_at) VALUES (?,?,?,1,?,?,?)`, outboxID, id, newCycle, now, now, now)
	if err != nil {
		return Event{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO event_replays (id,event_id,from_cycle,to_cycle,reason,actor_type,actor_fingerprint,created_at) VALUES (?,?,?,?,?,?,?,?)`, uuid.NewString(), id, e.CycleNo, newCycle, reason, actorType, fingerprint, now)
	if err != nil {
		return Event{}, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET cycle_no=?,delivery_seq=1,active_outbox_id=?,attempt_count=0,replay_count=replay_count+1,status=?,next_attempt_at=?,last_attempt_at=NULL,processed_at=NULL,processing_token=NULL,lease_expires_at=NULL,worker_id=NULL,dead_lettered_at=NULL,last_error_class=NULL,last_error_message=NULL,updated_at=? WHERE id=? AND status=?`, newCycle, outboxID, StatusRetryScheduled, now, now, id, StatusDeadLetter)
	if err != nil {
		return Event{}, err
	}
	if err = tx.Commit(); err != nil {
		return Event{}, err
	}
	return r.Get(ctx, id)
}

type DeliveryMessage struct {
	OutboxID, EventID    string
	CycleNo, DeliverySeq int
}

func (r *Repository) Claim(ctx context.Context, msg DeliveryMessage, workerID string, lease time.Duration) (Event, Attempt, bool, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, Attempt{}, false, err
	}
	defer tx.Rollback()
	e, err := scanEvent(tx.QueryRowContext(ctx, eventSelect+` WHERE id=? FOR UPDATE`, msg.EventID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Event{}, Attempt{}, false, nil
		}
		return Event{}, Attempt{}, false, err
	}
	if e.CycleNo != msg.CycleNo || e.DeliverySeq != msg.DeliverySeq || e.ActiveOutboxID == nil || *e.ActiveOutboxID != msg.OutboxID || (e.Status != StatusReceived && e.Status != StatusQueued && e.Status != StatusRetryScheduled) {
		return e, Attempt{}, false, nil
	}
	ob, err := getOutboxTx(ctx, tx, msg.OutboxID)
	if err != nil {
		return Event{}, Attempt{}, false, err
	}
	now := time.Now().UTC()
	if ob.CycleNo != e.CycleNo || ob.DeliverySeq != e.DeliverySeq || now.Before(ob.AvailableAt) || now.Before(ob.NextPublishAt) && e.Status == StatusRetryScheduled {
		return e, Attempt{}, false, nil
	}
	if e.Status == StatusRetryScheduled && (e.NextAttemptAt == nil || now.Before(*e.NextAttemptAt)) {
		return e, Attempt{}, false, nil
	}
	token := uuid.NewString()
	attemptNo := e.AttemptCount + 1
	expires := now.Add(lease)
	_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,attempt_count=?,processing_token=?,lease_expires_at=?,worker_id=?,last_attempt_at=?,active_outbox_id=NULL,updated_at=? WHERE id=? AND status IN (?,?,?) AND active_outbox_id=?`, StatusProcessing, attemptNo, token, expires, workerID, now, now, e.ID, StatusReceived, StatusQueued, StatusRetryScheduled, msg.OutboxID)
	if err != nil {
		return Event{}, Attempt{}, false, err
	}
	attempt := Attempt{ID: uuid.NewString(), EventID: e.ID, OutboxID: msg.OutboxID, CycleNo: e.CycleNo, AttemptNo: attemptNo, StartedAt: now}
	_, err = tx.ExecContext(ctx, `INSERT INTO webhook_attempts (id,event_id,cycle_no,attempt_no,started_at,created_at) VALUES (?,?,?,?,?,?)`, attempt.ID, attempt.EventID, attempt.CycleNo, attempt.AttemptNo, now, now)
	if err != nil {
		return Event{}, Attempt{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return Event{}, Attempt{}, false, err
	}
	e.Status = StatusProcessing
	e.AttemptCount = attemptNo
	e.ProcessingToken = &token
	e.LeaseExpiresAt = &expires
	e.WorkerID = &workerID
	e.ActiveOutboxID = nil
	return e, attempt, true, nil
}

type Completion struct {
	EventID, Token           string
	AttemptNo                int
	Outcome                  string
	HTTPStatus               *int
	ErrorClass, ErrorMessage *string
	Duration                 time.Duration
	MaxAttempts              int
	RetryDelay               time.Duration
}

func (r *Repository) Complete(ctx context.Context, c Completion) error {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	e, err := scanEvent(tx.QueryRowContext(ctx, eventSelect+` WHERE id=? FOR UPDATE`, c.EventID))
	if err != nil {
		return err
	}
	if e.Status != StatusProcessing || e.ProcessingToken == nil || *e.ProcessingToken != c.Token {
		return ErrStale
	}
	now := time.Now().UTC()
	durationMS := c.Duration.Milliseconds()
	_, err = tx.ExecContext(ctx, `UPDATE webhook_attempts SET completed_at=?,outcome=?,http_status=?,error_class=?,error_message=?,duration_ms=? WHERE event_id=? AND cycle_no=? AND attempt_no=?`, now, c.Outcome, c.HTTPStatus, c.ErrorClass, truncate(c.ErrorMessage, 1024), durationMS, e.ID, e.CycleNo, c.AttemptNo)
	if err != nil {
		return err
	}
	if c.Outcome == "success" {
		_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,processed_at=?,next_attempt_at=NULL,active_outbox_id=NULL,processing_token=NULL,lease_expires_at=NULL,worker_id=NULL,last_error_class=NULL,last_error_message=NULL,updated_at=? WHERE id=? AND status=? AND processing_token=?`, StatusProcessed, now, now, e.ID, StatusProcessing, c.Token)
	} else if c.Outcome == "permanent_failure" || c.AttemptNo >= c.MaxAttempts {
		_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,dead_lettered_at=?,next_attempt_at=NULL,processing_token=NULL,lease_expires_at=NULL,worker_id=NULL,active_outbox_id=NULL,last_error_class=?,last_error_message=?,updated_at=? WHERE id=? AND status=? AND processing_token=?`, StatusDeadLetter, now, c.ErrorClass, truncate(c.ErrorMessage, 1024), now, e.ID, StatusProcessing, c.Token)
	} else {
		next := now.Add(c.RetryDelay)
		seq := e.DeliverySeq + 1
		outboxID := uuid.NewString()
		_, err = tx.ExecContext(ctx, `INSERT INTO outbox_messages (id,event_id,cycle_no,delivery_seq,available_at,next_publish_at,created_at) VALUES (?,?,?,?,?,?,?)`, outboxID, e.ID, e.CycleNo, seq, next, next, now)
		if err == nil {
			_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,delivery_seq=?,active_outbox_id=?,next_attempt_at=?,processing_token=NULL,lease_expires_at=NULL,worker_id=NULL,last_error_class=?,last_error_message=?,updated_at=? WHERE id=? AND status=? AND processing_token=?`, StatusRetryScheduled, seq, outboxID, next, c.ErrorClass, truncate(c.ErrorMessage, 1024), now, e.ID, StatusProcessing, c.Token)
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Repository) ClaimOutbox(ctx context.Context, batch int, claimTimeout time.Duration) ([]Outbox, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	rows, err := tx.QueryContext(ctx, `SELECT o.id,o.event_id,o.cycle_no,o.delivery_seq,o.available_at,o.claimed_at,o.claim_token,o.first_published_at,o.last_published_at,o.publish_count,o.publish_attempts,o.next_publish_at,o.last_error FROM outbox_messages o JOIN webhook_events e ON e.id=o.event_id WHERE e.active_outbox_id=o.id AND e.status IN (?,?,?) AND o.available_at<=? AND o.next_publish_at<=? AND (o.claimed_at IS NULL OR o.claimed_at<?) ORDER BY o.next_publish_at,o.id LIMIT ? FOR UPDATE SKIP LOCKED`, StatusReceived, StatusQueued, StatusRetryScheduled, now, now, now.Add(-claimTimeout), batch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Outbox
	for rows.Next() {
		var o Outbox
		var claimed, first, last sql.NullTime
		var lastErr sql.NullString
		var tokenStr sql.NullString
		if err := rows.Scan(&o.ID, &o.EventID, &o.CycleNo, &o.DeliverySeq, &o.AvailableAt, &claimed, &tokenStr, &first, &last, &o.PublishCount, &o.PublishAttempts, &o.NextPublishAt, &lastErr); err != nil {
			return nil, err
		}
		if claimed.Valid {
			o.ClaimedAt = &claimed.Time
		}
		if tokenStr.Valid {
			o.ClaimToken = &tokenStr.String
		}
		if first.Valid {
			o.FirstPublished = &first.Time
		}
		if last.Valid {
			o.LastPublished = &last.Time
		}
		if lastErr.Valid {
			o.LastError = &lastErr.String
		}
		result = append(result, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// MySQL cannot execute another statement on the same connection while the
	// SELECT result set is still open. Read and close the locked rows first,
	// then update their claim tokens within the same transaction.
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for i := range result {
		newToken := uuid.NewString()
		if _, err := tx.ExecContext(ctx, `UPDATE outbox_messages SET claimed_at=?,claim_token=? WHERE id=? AND (claimed_at IS NULL OR claimed_at<?)`, now, newToken, result[i].ID, now.Add(-claimTimeout)); err != nil {
			return nil, err
		}
		result[i].ClaimedAt = &now
		result[i].ClaimToken = &newToken
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return result, nil
}

func (r *Repository) FinalizePublish(ctx context.Context, o Outbox, redelivery time.Duration) error {
	if o.ClaimToken == nil {
		return ErrStale
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	res, err := tx.ExecContext(ctx, `UPDATE outbox_messages SET first_published_at=COALESCE(first_published_at,?),last_published_at=?,publish_count=publish_count+1,next_publish_at=?,claimed_at=NULL,claim_token=NULL,last_error=NULL WHERE id=? AND claim_token=?`, now, now, now.Add(redelivery), o.ID, *o.ClaimToken)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrStale
	}
	eventUpdate, err := tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,updated_at=? WHERE id=? AND active_outbox_id=? AND cycle_no=? AND delivery_seq=? AND status IN (?,?)`, StatusQueued, now, o.EventID, o.ID, o.CycleNo, o.DeliverySeq, StatusReceived, StatusRetryScheduled)
	if err != nil {
		return err
	}
	if affected, _ := eventUpdate.RowsAffected(); affected == 0 {
		// The Outbox publication is still durable and must be committed. The
		// Event transition is fenced by the current pointer/status, so a later
		// Worker or Reconciler state must never be overwritten back to queued.
		if err := tx.Commit(); err != nil {
			return err
		}
		return ErrPublisherTransitionSkipped
	}
	return tx.Commit()
}

func (r *Repository) FailPublish(ctx context.Context, o Outbox, retryAfter time.Duration, message string) error {
	if o.ClaimToken == nil {
		return ErrStale
	}
	_, err := r.DB.ExecContext(ctx, `UPDATE outbox_messages SET publish_attempts=publish_attempts+1,last_error=?,next_publish_at=?,claimed_at=NULL,claim_token=NULL WHERE id=? AND claim_token=?`, truncateString(message, 1024), time.Now().UTC().Add(retryAfter), o.ID, *o.ClaimToken)
	return err
}

func (r *Repository) CleanupOutbox(ctx context.Context, retention time.Duration) (int64, error) {
	cutoff := time.Now().UTC().Add(-retention)
	res, err := r.DB.ExecContext(ctx, `DELETE o FROM outbox_messages o JOIN webhook_events e ON e.id=o.event_id WHERE o.first_published_at IS NOT NULL AND o.first_published_at<? AND e.status IN (?,?)`, cutoff, StatusProcessed, StatusDeadLetter)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

type ReconcileStats struct {
	Recovered             int
	Repaired              int
	DeadLetteredProviders []string
}

func (r *Repository) Reconcile(ctx context.Context, maxAttempts int, retryDelay func(int) time.Duration, limit int) (ReconcileStats, error) {
	var stats ReconcileStats
	for stats.Recovered+stats.Repaired < limit {
		if ok, provider, deadLettered, err := r.recoverOne(ctx, maxAttempts, retryDelay); err != nil {
			return stats, err
		} else if ok {
			stats.Recovered++
			if deadLettered {
				stats.DeadLetteredProviders = append(stats.DeadLetteredProviders, provider)
			}
			continue
		}
		if ok, err := r.repairOne(ctx); err != nil {
			return stats, err
		} else if ok {
			stats.Repaired++
			continue
		}
		break
	}
	return stats, nil
}

func (r *Repository) recoverOne(ctx context.Context, maxAttempts int, retryDelay func(int) time.Duration) (bool, string, bool, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, "", false, err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	var id string
	err = tx.QueryRowContext(ctx, `SELECT id FROM webhook_events WHERE status=? AND lease_expires_at<? ORDER BY lease_expires_at LIMIT 1 FOR UPDATE SKIP LOCKED`, StatusProcessing, now).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", false, nil
	}
	if err != nil {
		return false, "", false, err
	}
	e, err := scanEvent(tx.QueryRowContext(ctx, eventSelect+` WHERE id=? FOR UPDATE`, id))
	if err != nil {
		return false, "", false, err
	}
	if e.Status != StatusProcessing || e.LeaseExpiresAt == nil || e.LeaseExpiresAt.After(now) {
		return false, "", false, nil
	}
	if _, err = tx.ExecContext(ctx, `UPDATE webhook_attempts SET completed_at=?,outcome=? WHERE event_id=? AND cycle_no=? AND attempt_no=? AND outcome IS NULL`, now, "abandoned", e.ID, e.CycleNo, e.AttemptCount); err != nil {
		return false, "", false, err
	}
	deadLettered := false
	if e.AttemptCount >= maxAttempts {
		_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,dead_lettered_at=?,next_attempt_at=NULL,processing_token=NULL,lease_expires_at=NULL,worker_id=NULL,active_outbox_id=NULL,updated_at=? WHERE id=? AND status=?`, StatusDeadLetter, now, now, e.ID, StatusProcessing)
		deadLettered = true
	} else {
		next := now.Add(retryDelay(e.AttemptCount))
		seq := e.DeliverySeq + 1
		outboxID := uuid.NewString()
		_, err = tx.ExecContext(ctx, `INSERT INTO outbox_messages (id,event_id,cycle_no,delivery_seq,available_at,next_publish_at,created_at) VALUES (?,?,?,?,?,?,?)`, outboxID, e.ID, e.CycleNo, seq, next, next, now)
		if err == nil {
			_, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status=?,delivery_seq=?,active_outbox_id=?,next_attempt_at=?,processing_token=NULL,lease_expires_at=NULL,worker_id=NULL,updated_at=? WHERE id=? AND status=?`, StatusRetryScheduled, seq, outboxID, next, now, e.ID, StatusProcessing)
		}
	}
	if err != nil {
		return false, "", false, err
	}
	return true, e.Provider, deadLettered, tx.Commit()
}

func (r *Repository) repairOne(ctx context.Context) (bool, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var id string
	err = tx.QueryRowContext(ctx, `SELECT e.id FROM webhook_events e LEFT JOIN outbox_messages o ON o.id=e.active_outbox_id AND o.event_id=e.id AND o.cycle_no=e.cycle_no AND o.delivery_seq=e.delivery_seq WHERE e.status IN (?,?,?) AND (e.active_outbox_id IS NULL OR o.id IS NULL) ORDER BY e.updated_at LIMIT 1 FOR UPDATE SKIP LOCKED`, StatusReceived, StatusQueued, StatusRetryScheduled).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	e, err := scanEvent(tx.QueryRowContext(ctx, eventSelect+` WHERE id=? FOR UPDATE`, id))
	if err != nil {
		return false, err
	}
	var existing string
	err = tx.QueryRowContext(ctx, `SELECT id FROM outbox_messages WHERE event_id=? AND cycle_no=? AND delivery_seq=?`, e.ID, e.CycleNo, e.DeliverySeq).Scan(&existing)
	now := time.Now().UTC()
	if errors.Is(err, sql.ErrNoRows) {
		available := now
		if e.Status == StatusRetryScheduled && e.NextAttemptAt != nil {
			available = *e.NextAttemptAt
		}
		existing = uuid.NewString()
		_, err = tx.ExecContext(ctx, `INSERT INTO outbox_messages (id,event_id,cycle_no,delivery_seq,available_at,next_publish_at,created_at) VALUES (?,?,?,?,?,?,?)`, existing, e.ID, e.CycleNo, e.DeliverySeq, available, available, now)
	}
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE webhook_events SET active_outbox_id=?,updated_at=? WHERE id=? AND status IN (?,?,?)`, existing, now, e.ID, StatusReceived, StatusQueued, StatusRetryScheduled); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func getOutboxTx(ctx context.Context, tx *sql.Tx, id string) (Outbox, error) {
	var o Outbox
	var claimed, first, last sql.NullTime
	var lastErr sql.NullString
	var token sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT id,event_id,cycle_no,delivery_seq,available_at,claimed_at,claim_token,first_published_at,last_published_at,publish_count,publish_attempts,next_publish_at,last_error FROM outbox_messages WHERE id=?`, id).Scan(&o.ID, &o.EventID, &o.CycleNo, &o.DeliverySeq, &o.AvailableAt, &claimed, &token, &first, &last, &o.PublishCount, &o.PublishAttempts, &o.NextPublishAt, &lastErr)
	if err != nil {
		return Outbox{}, err
	}
	if claimed.Valid {
		o.ClaimedAt = &claimed.Time
	}
	if token.Valid {
		o.ClaimToken = &token.String
	}
	if first.Valid {
		o.FirstPublished = &first.Time
	}
	if last.Valid {
		o.LastPublished = &last.Time
	}
	if lastErr.Valid {
		o.LastError = &lastErr.String
	}
	return o, nil
}

const eventSelect = `SELECT id,provider,external_event_id,event_type,occurred_at,raw_payload,payload_json,payload_sha256,status,cycle_no,delivery_seq,active_outbox_id,attempt_count,replay_count,received_at,last_attempt_at,next_attempt_at,processed_at,dead_lettered_at,processing_token,lease_expires_at,worker_id,last_error_class,last_error_message,updated_at FROM webhook_events`

type scanner interface{ Scan(...any) error }

func scanEvent(s scanner) (Event, error) {
	var e Event
	var provider, external []byte
	var occurred, lastAttempt, nextAttempt, processed, dead, lease sql.NullTime
	var active, token, worker, cls, msg sql.NullString
	err := s.Scan(&e.ID, &provider, &external, &e.EventType, &occurred, &e.RawPayload, &e.PayloadJSON, &e.PayloadSHA256, &e.Status, &e.CycleNo, &e.DeliverySeq, &active, &e.AttemptCount, &e.ReplayCount, &e.ReceivedAt, &lastAttempt, &nextAttempt, &processed, &dead, &token, &lease, &worker, &cls, &msg, &e.UpdatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Event{}, ErrNotFound
		}
		return Event{}, err
	}
	e.Provider = string(provider)
	e.ExternalEventID = string(external)
	if occurred.Valid {
		e.OccurredAt = &occurred.Time
	}
	if active.Valid {
		e.ActiveOutboxID = &active.String
	}
	if lastAttempt.Valid {
		e.LastAttemptAt = &lastAttempt.Time
	}
	if nextAttempt.Valid {
		e.NextAttemptAt = &nextAttempt.Time
	}
	if processed.Valid {
		e.ProcessedAt = &processed.Time
	}
	if dead.Valid {
		e.DeadLetteredAt = &dead.Time
	}
	if token.Valid {
		e.ProcessingToken = &token.String
	}
	if lease.Valid {
		e.LeaseExpiresAt = &lease.Time
	}
	if worker.Valid {
		e.WorkerID = &worker.String
	}
	if cls.Valid {
		e.LastErrorClass = &cls.String
	}
	if msg.Valid {
		e.LastErrorMessage = &msg.String
	}
	return e, nil
}

func truncate(value *string, max int) *string {
	if value == nil {
		return nil
	}
	v := truncateString(*value, max)
	return &v
}
func truncateString(value string, max int) string {
	if len(value) > max {
		return value[:max]
	}
	return value
}
