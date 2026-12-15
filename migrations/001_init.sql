CREATE TABLE IF NOT EXISTS webhook_events (
    id CHAR(36) NOT NULL PRIMARY KEY,
    provider VARBINARY(32) NOT NULL,
    external_event_id VARBINARY(255) NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    occurred_at DATETIME(6) NULL,
    raw_payload MEDIUMBLOB NOT NULL,
    payload_json JSON NOT NULL,
    payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    status VARCHAR(32) NOT NULL,
    cycle_no INT NOT NULL,
    delivery_seq INT NOT NULL,
    active_outbox_id CHAR(36) NULL,
    attempt_count INT NOT NULL DEFAULT 0,
    replay_count INT NOT NULL DEFAULT 0,
    received_at DATETIME(6) NOT NULL,
    last_attempt_at DATETIME(6) NULL,
    next_attempt_at DATETIME(6) NULL,
    processed_at DATETIME(6) NULL,
    dead_lettered_at DATETIME(6) NULL,
    processing_token CHAR(36) NULL,
    lease_expires_at DATETIME(6) NULL,
    worker_id VARCHAR(128) NULL,
    last_error_class VARCHAR(64) NULL,
    last_error_message VARCHAR(1024) NULL,
    updated_at DATETIME(6) NOT NULL,
    UNIQUE KEY uq_webhook_provider_external (provider, external_event_id),
    KEY idx_events_status_schedule (status, next_attempt_at, id),
    KEY idx_events_lease (status, lease_expires_at, id),
    KEY idx_events_received (received_at, id),
    KEY idx_events_provider_type (provider, event_type),
    KEY idx_events_active_outbox (active_outbox_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS outbox_messages (
    id CHAR(36) NOT NULL PRIMARY KEY,
    event_id CHAR(36) NOT NULL,
    cycle_no INT NOT NULL,
    delivery_seq INT NOT NULL,
    available_at DATETIME(6) NOT NULL,
    claimed_at DATETIME(6) NULL,
    claim_token CHAR(36) NULL,
    first_published_at DATETIME(6) NULL,
    last_published_at DATETIME(6) NULL,
    publish_count INT NOT NULL DEFAULT 0,
    publish_attempts INT NOT NULL DEFAULT 0,
    next_publish_at DATETIME(6) NOT NULL,
    last_error VARCHAR(1024) NULL,
    created_at DATETIME(6) NOT NULL,
    UNIQUE KEY uq_outbox_event_delivery (event_id, cycle_no, delivery_seq),
    KEY idx_outbox_claim (next_publish_at, available_at, claimed_at, id),
    KEY idx_outbox_event_delivery (event_id, cycle_no, delivery_seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS webhook_attempts (
    id CHAR(36) NOT NULL PRIMARY KEY,
    event_id CHAR(36) NOT NULL,
    cycle_no INT NOT NULL,
    attempt_no INT NOT NULL,
    started_at DATETIME(6) NOT NULL,
    completed_at DATETIME(6) NULL,
    outcome VARCHAR(32) NULL,
    http_status INT NULL,
    error_class VARCHAR(64) NULL,
    error_message VARCHAR(1024) NULL,
    duration_ms BIGINT NULL,
    created_at DATETIME(6) NOT NULL,
    UNIQUE KEY uq_attempt (event_id, cycle_no, attempt_no),
    KEY idx_attempt_event (event_id, cycle_no, attempt_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS event_replays (
    id CHAR(36) NOT NULL PRIMARY KEY,
    event_id CHAR(36) NOT NULL,
    from_cycle INT NOT NULL,
    to_cycle INT NOT NULL,
    reason VARCHAR(1024) NOT NULL,
    actor_type VARCHAR(32) NOT NULL,
    actor_fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at DATETIME(6) NOT NULL,
    UNIQUE KEY uq_replay_cycle (event_id, to_cycle),
    KEY idx_replays_event (event_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS webhook_conflicts (
    id CHAR(36) NOT NULL PRIMARY KEY,
    event_id CHAR(36) NOT NULL,
    observed_payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payload_size INT NOT NULL,
    first_seen_at DATETIME(6) NOT NULL,
    last_seen_at DATETIME(6) NOT NULL,
    occurrence_count INT NOT NULL DEFAULT 1,
    UNIQUE KEY uq_conflict_hash (event_id, observed_payload_sha256),
    KEY idx_conflicts_event (event_id, last_seen_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
