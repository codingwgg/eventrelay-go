# EventRelay

**Crash-safe webhook ingestion and delivery for unreliable real-world integrations.**

EventRelay is a production-oriented Go service that accepts third-party webhooks, persists them durably in MySQL, delivers them asynchronously through Redis Streams, and survives duplicates, retries, worker crashes, dispatcher crashes, Redis loss, and manual replay.

**Go · MySQL 8 · Redis Streams · Docker · Prometheus · Server-rendered Demo UI**

> A webhook endpoint is easy. Reliable delivery under failure is the hard part.

## Run from a clean clone

Use Docker Compose v2, Make, Bash, curl, jq, OpenSSL and xxd. The synthetic
stack uses only the checked-in integration template. No sibling repository,
provider credentials or host Go installation are needed for these commands.

~~~sh
make preview
# Open http://127.0.0.1:18083
make preview-smoke  # optional browser-flow checks using Python 3.10+
make preview-down   # remove this preview and its disposable volumes
make integration    # 17 failure scenarios, separate from Go unit tests
~~~

Local demonstration only. The UI has administrator capabilities and the test
secrets are public. Keep every port on loopback. Never expose this stack through
a tunnel. Use Python 3.10+ for `make package`.

## Demo Dashboard

The local operator dashboard makes the delivery lifecycle visible without exposing the Admin token to the browser.

![EventRelay overview dashboard](docs/images/dashboard.png)

The event detail view shows persisted processing history across retries and replay cycles.

![EventRelay event processing detail](docs/images/event-detail.png)

### One failure scenario, summarized

The built-in retry demo intentionally fails twice before succeeding:

```text
HTTP 500
   ↓ retry
HTTP 500
   ↓ retry
HTTP 200
```

And verifies:

```text
HTTP attempts               = 3
Unique Idempotency-Key      = 1
Successful business effects = 1
```

That demonstrates **at-least-once HTTP delivery with downstream-enforced idempotency**.
EventRelay keeps the key stable; the downstream must deduplicate successful effects by
that key while allowing failed requests with no effect to be retried. The demo asserts
these counters for one event's key, not totals across all scenarios.

---

## Why EventRelay Exists

Third-party webhooks are not reliable exactly-once messages. Providers can retry the same event, networks can fail after a request succeeds, workers can crash mid-flight, Redis can lose transient transport state, and operators may need to replay a dead-lettered event after fixing a downstream problem.

EventRelay is designed around those failure windows instead of the happy path.

It demonstrates:

- durable webhook acceptance after a MySQL transaction commits;
- database-backed ingress idempotency;
- transactional Outbox scheduling;
- Redis Streams as transport, not the source of truth;
- retry with backoff and dead-letter handling;
- stale-message and stale-worker fencing;
- recovery after Dispatcher and Worker crash windows;
- stable downstream idempotency keys across retries and replay cycles;
- audited manual Replay;
- structured logs, health checks, and process-local Prometheus metrics;
- a lightweight operator UI that does not bypass the backend boundary.

---

## Architecture

```mermaid
flowchart LR
    P[Webhook Provider] --> A[Ingress API]
    A -->|transaction| M[("MySQL: Event + Active Outbox")]
    M --> D[Dispatcher]
    D -->|XADD| R[(Redis Streams)]
    R --> W[Worker]
    W --> DS[Downstream API]

    B[Browser] --> UI[Demo UI :8083]
    UI -->|server-side Admin token| ADMIN[Admin API]
    ADMIN --> M
```

### Responsibility split

| Component | Responsibility |
| --- | --- |
| **API** | Signature verification, payload validation, durable ingress, database idempotency |
| **MySQL** | Durable source of truth for events, attempts, Outbox, conflicts, replay history |
| **Dispatcher** | Claims active Outbox rows, publishes to Redis, performs reconciliation |
| **Redis Streams** | Delivery and worker coordination layer |
| **Worker** | Claims valid deliveries, calls downstream, applies retry / DLQ transitions |
| **Demo UI** | Read/operator interface through the Admin API; no direct MySQL or Redis access |

---

## Reliability Model

EventRelay intentionally does **not** claim exactly-once processing across arbitrary HTTP systems.

| Failure / condition | Expected behavior |
| --- | --- |
| Duplicate provider delivery | One logical event row; duplicate request is acknowledged |
| Same event ID with different payload | Recorded as a payload conflict; no second business event |
| Redis unavailable during ingress | Event remains durably accepted in MySQL |
| Redis Stream data lost | The same active Outbox can be republished |
| Dispatcher crashes before `XADD` | Claim expires and another Dispatcher can recover |
| Dispatcher crashes after `XADD` but before finalize | Same Outbox may be published again; duplicate delivery is safe |
| Old Redis delivery arrives late | `cycle_no + delivery_seq + active_outbox_id` fencing rejects it |
| Old Worker completes after lease loss | `processing_token` fencing prevents stale database writes |
| Retryable downstream failure | New delivery sequence is scheduled with backoff |
| Permanent failure / max attempts | Event moves to `dead_letter` |
| Manual Replay | New processing cycle; historical attempts remain intact |
| Downstream receives the same event again | Stable `Idempotency-Key` lets the downstream suppress duplicate effects |

### Transport redelivery is not processing retry

EventRelay separates two concepts deliberately:

- **Transport redelivery** republishes the **same Outbox** after transport loss. It does not increment the delivery sequence.
- **Processing retry** follows a claimed processing attempt, including recovery of an expired processing lease. It creates a new delivery sequence and applies retry backoff.

This distinction keeps Redis transport failures from being mistaken for business-processing failures.

---

## Verified Failure Scenarios

The isolated Docker integration suite starts with clean MySQL and Redis volumes and currently verifies **17 scenarios**, including:

- duplicate ingress and payload conflicts;
- 50 concurrent duplicate webhook deliveries;
- durable ingress while Redis is unavailable;
- Redis Stream loss and Outbox recovery;
- same-cycle stale delivery rejection;
- Outbox pointer repair and concurrent Reconciler ownership;
- expired processing lease at the attempt limit;
- `500 → retry → 500 → retry → 200`;
- failed-idempotency Replay;
- Publisher restart recovery;
- crash after Outbox claim but before `XADD`;
- crash after `XADD` but before publish finalization;
- Publisher/Worker state-transition fencing;
- concurrent Dispatcher claims;
- missing-Outbox repair;
- health and process-local metrics endpoints.

Run the verification suite with:

```bash
make check
make integration
```

`make check` formats Go code, runs unit tests, the Go race detector, and `go vet`.
It requires Go 1.27.5 and a C compiler for race detection. The same unit, race, vet
and integration checks are configured in [.github/workflows/ci.yml](.github/workflows/ci.yml).

See [docs/verification.md](docs/verification.md) for the complete scenario list and acceptance procedure.

---

## Optional shared-infrastructure demo

### Prerequisites

- Docker / Docker Compose v2
- Make, Bash, `curl`, `jq`, OpenSSL and xxd for the demo/integration scripts
- the sibling `shared-infra` project running MySQL and Redis
- an EventRelay `.env` created from `.env.example`

With shared MySQL/Redis and the application database/user already provisioned,
run from the `eventrelay-go` directory:

```bash
cp .env.example .env  # first setup only; do not overwrite an existing configuration
```

Edit `.env`: fill in the application MySQL credentials, the shared Redis password,
and the webhook/admin/audit secrets. Then run:

```bash
make demo
```

`shared-infra` owns infrastructure and database/user provisioning; EventRelay owns
schema migrations. One `.env` supplies runtime and migration configuration—no
MySQL administrator credentials are needed in this project.

`make demo` applies migrations automatically and overrides `DOWNSTREAM_URL` with
`http://mock-sink:8082/events`. No real business endpoint is required. Each run
recreates the application containers and adds new demo events.
For the core services alone, configure a real downstream and run `make migrate`
followed by `make up`.

Open:

```text
http://localhost:8083
```

The demo starts:

- API
- Dispatcher
- Worker
- Mock Sink
- Demo UI

and generates four scenarios:

1. normal delivery;
2. duplicate webhook delivery;
3. two transient failures followed by success;
4. permanent failure, dead letter, and Replay.

Stop the demo with:

```bash
make demo-down
```

### Fastest reliability check

If you only want to verify the reliability model, the integration suite is self-contained:

```bash
make integration
```

It uses `.env.integration.example`, isolated integration-only MySQL and Redis
volumes, and removes those volumes after the run; shared infrastructure is not required.
Each run uses a unique Compose project. Default host ports are 19080–19082
and 20091–20092. For concurrent runs, set distinct RELAY_API_PORT,
RELAY_HEALTH_PORT, RELAY_SINK_PORT, RELAY_WORKER_METRICS_PORT and
RELAY_DISPATCHER_METRICS_PORT values. Preview ports are 18080–18085.

If the integration application images have already been built from the current
source, `INTEGRATION_NO_BUILD=1 make integration` skips rebuilding them. Cached
base images alone are not sufficient; the default run builds application images.

---

## Demo UI

The dashboard is intentionally small. It exists to make backend behavior observable, not to turn EventRelay into a SaaS admin product.

It provides:

- **Overview** — total events, processed / retrying / dead-letter counts, recent events;
- **Events** — status/provider/type filtering with cursor pagination;
- **Event Detail** — event metadata, attempt timeline, errors, replay history, payload conflicts, collapsible JSON;
- **Replay** — confirmed Replay for dead-letter events with a required reason.

Security boundary:

- the browser never receives `ADMIN_TOKEN`;
- Demo UI acts as a small BFF and calls the Admin API server-side;
- HTML is rendered with Go `html/template` escaping;
- Replay uses CSRF and Origin checks;
- the Demo UI is loopback-bound by default and is **not** intended to be a public production admin panel.

`make demo-ui` starts API/UI without generating events; apply migrations first.
`make demo-ui-smoke` tests a running idle demo stack, including Replay (Python 3
required). It temporarily changes Mock Sink behavior, so do not run it alongside
another demo scenario.

See [docs/demo-ui.md](docs/demo-ui.md).

---

## API Surface

### Webhook ingress

```text
POST /v1/webhooks/demo
POST /v1/webhooks/stripe
```

### Admin API

```text
GET  /v1/admin/summary
GET  /v1/admin/events
GET  /v1/admin/events/{id}
POST /v1/admin/events/{id}/replay
```

### Health and metrics

```text
GET /health/live
GET /health/ready
GET /metrics
```

API, Dispatcher, and Worker expose process-local health/metrics endpoints appropriate to their responsibilities.

Full contract: [docs/openapi.yaml](docs/openapi.yaml).

---

## Core Delivery Semantics

- Ingress is durable only after the MySQL transaction commits.
- MySQL is the durable source of truth.
- Redis is a delivery/coordination layer and may lose transport state without losing accepted events.
- Processing is at-least-once.
- Only the Event's current `active_outbox_id` is eligible for a new Worker claim.
- Redis loss republishes the same Outbox; it does not advance `delivery_seq`.
- A real processing retry advances `delivery_seq`.
- Replay advances `cycle_no` and preserves historical attempts.
- Worker completion is fenced by a database `processing_token`.
- The downstream `Idempotency-Key` remains stable across retry attempts and Replay cycles.

The complete current specification is maintained in [docs/specification.md](docs/specification.md).

---

## Observability

EventRelay uses structured `log/slog` logging and process-local Prometheus metrics.

Examples include:

```text
eventrelay_webhook_requests_total
eventrelay_events_processed_total
eventrelay_events_dead_letter_total
eventrelay_attempts_total
eventrelay_attempt_duration_seconds
eventrelay_outbox_publish_total
eventrelay_stale_delivery_total
eventrelay_integrity_errors_total
```

High-cardinality Event IDs are used in logs, not Prometheus labels.

---

## Project Layout

```text
cmd/
  api/
  dispatcher/
  worker/
  mock-sink/
  demo-ui/

internal/
  event/
  outbox/
  worker/
  downstream/
  provider/
  observability/
  demoui/
  storage/mysql/

migrations/
docs/
scripts/
```

---

## Design Boundaries

EventRelay is intentionally scoped to reliable webhook delivery and recovery.

It does **not** include:

- user registration or OAuth;
- RBAC / organizations / multi-tenancy;
- billing or subscription management;
- Kafka or Kubernetes;
- a large frontend framework;
- a public authenticated admin product;
- an exactly-once guarantee across arbitrary downstream systems.

The narrow scope is deliberate: the project focuses on **backend reliability, failure recovery, and honest delivery semantics**.

---

## Documentation

- [Current specification](docs/specification.md)
- [OpenAPI](docs/openapi.yaml)
- [Verification and failure scenarios](docs/verification.md)
- [Demo UI notes](docs/demo-ui.md)
- [Database migration](migrations/001_init.sql)

---

## Public Package

Create a clean public archive with:

```bash
make package
```

The package excludes local `.env` files, backups, runtime artifacts, and macOS metadata.
