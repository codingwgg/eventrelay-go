package event

import "time"

const (
	StatusReceived       = "received"
	StatusQueued         = "queued"
	StatusProcessing     = "processing"
	StatusRetryScheduled = "retry_scheduled"
	StatusProcessed      = "processed"
	StatusDeadLetter     = "dead_letter"
)

type IncomingEvent struct {
	ExternalEventID string
	EventType       string
	OccurredAt      *time.Time
	RawPayload      []byte
}

type Event struct {
	ID               string
	Provider         string
	ExternalEventID  string
	EventType        string
	OccurredAt       *time.Time
	RawPayload       []byte
	PayloadJSON      []byte
	PayloadSHA256    string
	Status           string
	CycleNo          int
	DeliverySeq      int
	ActiveOutboxID   *string
	AttemptCount     int
	ReplayCount      int
	ReceivedAt       time.Time
	LastAttemptAt    *time.Time
	NextAttemptAt    *time.Time
	ProcessedAt      *time.Time
	DeadLetteredAt   *time.Time
	ProcessingToken  *string
	LeaseExpiresAt   *time.Time
	WorkerID         *string
	LastErrorClass   *string
	LastErrorMessage *string
	UpdatedAt        time.Time
}

type Attempt struct {
	ID           string     `json:"id"`
	EventID      string     `json:"event_id"`
	OutboxID     string     `json:"outbox_id"`
	CycleNo      int        `json:"cycle_no"`
	AttemptNo    int        `json:"attempt_no"`
	StartedAt    time.Time  `json:"started_at"`
	CompletedAt  *time.Time `json:"completed_at"`
	Outcome      string     `json:"outcome"`
	HTTPStatus   *int       `json:"http_status"`
	ErrorClass   *string    `json:"error_class"`
	ErrorMessage *string    `json:"error_message"`
	DurationMS   *int64     `json:"duration_ms"`
}

type Outbox struct {
	ID              string
	EventID         string
	CycleNo         int
	DeliverySeq     int
	AvailableAt     time.Time
	ClaimedAt       *time.Time
	ClaimToken      *string
	FirstPublished  *time.Time
	LastPublished   *time.Time
	PublishCount    int
	PublishAttempts int
	NextPublishAt   time.Time
	LastError       *string
}

type Replay struct {
	ID               string    `json:"id"`
	EventID          string    `json:"event_id"`
	FromCycle        int       `json:"from_cycle"`
	ToCycle          int       `json:"to_cycle"`
	Reason           string    `json:"reason"`
	ActorType        string    `json:"actor_type"`
	ActorFingerprint string    `json:"actor_fingerprint"`
	CreatedAt        time.Time `json:"created_at"`
}

type Conflict struct {
	ID                    string    `json:"id"`
	EventID               string    `json:"event_id"`
	ObservedPayloadSHA256 string    `json:"observed_payload_sha256"`
	PayloadSize           int       `json:"payload_size"`
	FirstSeenAt           time.Time `json:"first_seen_at"`
	LastSeenAt            time.Time `json:"last_seen_at"`
	OccurrenceCount       int       `json:"occurrence_count"`
}
