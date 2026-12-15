# EventRelay Implementation Specification

Status: Golden

This file is the implementation-facing consolidation of the approved EventRelay reliability model.

It is the single current specification source for the implementation. API paths
may retain their public `/v1/...` prefix; that prefix is a route compatibility
identifier, not a product release label.

## Core invariants

- An accepted webhook and its first Outbox row commit in one MySQL transaction.
- MySQL is the durable source of truth; Redis Streams is transport and worker coordination only.
- At most one current Outbox exists for an Event `cycle_no` and `delivery_seq`.
- Only the Event's `active_outbox_id` may be claimed by a Worker for a new processing attempt.
- A stale Redis message is ACKed without creating an Attempt.
- A stale Worker completion cannot change Event state or overwrite a newer processing lease.
- A Publisher claim token fences late XADD finalization.
- Redis redelivery republishes the same Outbox and does not increment `delivery_seq`.
- Processing Retry and Replay create a new `delivery_seq` or cycle as described below.
- External delivery is at-least-once; the stable downstream idempotency key is required for one business effect.

## Durable model

MySQL is the durable source of truth. Every accepted webhook is inserted together with its initial Outbox row in one transaction. Redis Streams is transport and worker coordination only.

`webhook_events` owns the current processing generation and delivery pointer:

```text
cycle_no
delivery_seq
active_outbox_id
attempt_count
status
processing_token
lease_expires_at
worker_id
next_attempt_at
```

For `received`, `queued`, and `retry_scheduled`, `active_outbox_id` points to the only Outbox eligible for a new Worker claim. Claiming atomically clears the pointer and creates the Attempt. Processing Retry, Lease Recovery, and Manual Replay create a new delivery sequence; Redis loss republishes the same Outbox and does not increment the sequence.

## Redis message fence

Every Redis message contains:

```text
outbox_id
event_id
cycle_no
delivery_seq
```

The Worker ACKs and discards a message unless all three message identifiers match the current Event pointer. This protects both Replay generations and late messages from earlier deliveries in the same generation.

## Transactions

- Ingress: Event insert + initial Outbox insert.
- Publisher claim: select eligible Outbox rows with `FOR UPDATE SKIP LOCKED`, set `claim_token`, commit, then call Redis.
- Publisher finalize: update Outbox only with the same `claim_token`; update Event status only with matching Event pointer and expected status.
- Worker claim: lock Event, validate message and schedule, assign processing token and lease, increment attempt count, and insert Attempt.
- Worker completion: validate processing token; update Attempt and Event. Retry creates the next Outbox in the same transaction.
- Replay: lock the dead-letter Event, create the new-cycle Outbox and Replay Audit, then update the Event in one transaction.
- Reconciler: lock expired or broken Events with `SKIP LOCKED`; rebind an existing current Outbox before creating a missing one.

## State transitions

`received`, `queued`, and `retry_scheduled` are all legal entry points into
`processing` when the current Outbox is eligible. Successful processing moves
to `processed`; a permanent failure or an exhausted attempt budget moves to
`dead_letter`; a retryable failure creates the next delivery sequence and moves
back to `retry_scheduled`. Replay creates a new cycle from `dead_letter`.

The Publisher may move `received` or `retry_scheduled` to `queued` only while
the Event pointer, cycle, delivery sequence, and status still match. An
affected-row count of zero is a fenced transition skip, not permission to
overwrite a newer Event state.

## Component failure semantics

- Publisher claim is committed before Redis `XADD`. If the process stops before
  `XADD`, the claim expires and another Publisher may claim the same Outbox.
- If `XADD` succeeds and finalization is lost, the same Outbox may be published
  again. Worker fencing and the downstream idempotency key keep the business
  effect singular.
- Worker claim creates the processing token, lease and Attempt atomically. A
  late completion is rejected by the token fence.
- Reconciler recovers expired leases and repairs a missing pointer or missing
  current Outbox under row locks. Concurrent Reconcilers must create at most
  one current Outbox.
- Manual Replay is an audited transaction that creates the next cycle and a
  new Outbox without deleting prior Attempts or Replay records.

## Recovery

Publisher republishes the same active Outbox after `TRANSPORT_REDELIVERY_INTERVAL`. A claim expires after `OUTBOX_CLAIM_TIMEOUT`; Redis command timeout must be shorter. A processing lease expires after `PROCESSING_LEASE`; abandoned Attempts count toward `MAX_ATTEMPTS`.

Expired processing either schedules the next retry with the standard backoff or moves the Event to `dead_letter` when the attempt limit is reached. Terminal Outbox rows may be cleaned after the configured retention period; Event history remains available for audit.

## Transport Redelivery vs Processing Retry

Transport redelivery is a Redis/Publisher recovery action. It republishes the
same Outbox row with the same `cycle_no` and `delivery_seq`; it must not create
an Attempt or change the processing generation. Processing Retry is caused by
a downstream retryable result or an expired Worker lease. It completes the
current Attempt, increments `delivery_seq`, creates a new Outbox row and
waits for the retry schedule. Manual Replay creates a new `cycle_no` and
resets `delivery_seq` to one while preserving all prior history.

## External side effects

Delivery is at-least-once. The downstream `Idempotency-Key` is `<provider>:<external_event_id>` and is stable across attempts and replay cycles. Downstream systems must cache successful side effects and must not permanently lock a key for a failed request that produced no effect.

The downstream protocol must treat the idempotency key as the business-effect
identity: a repeated request with the same key must return the previously
successful result without applying the effect again. A failed request that did
not apply an effect must remain retryable. EventRelay cannot infer or repair a
downstream side effect that violates this protocol.

## Required verification

```text
go test ./...
go test -race ./...
go vet ./...
```

Integration coverage must include duplicate ingress, Redis outage and Stream
loss, same-cycle stale delivery fencing, Publisher claim timeout recovery,
Publisher XADD-before-finalize recovery, Publisher transition fencing after a
Worker claim, concurrent Dispatcher claims, pointer repair with a missing
Outbox, a `500 -> retry -> 500 -> retry -> 200` chain, lease recovery at
`MAX_ATTEMPTS`, and failed-idempotency Replay.
