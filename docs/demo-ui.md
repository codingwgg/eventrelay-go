# Demo UI delivery notes

## Running

Use the existing shared-infrastructure setup and single `.env`:

```sh
make demo
# Open http://localhost:8083
make demo-ui-smoke
```

Demo starts API, Dispatcher, Worker, Mock Sink and Demo UI. UI belongs to the
`demo` profile, published on `127.0.0.1:8083`. `make demo-ui` starts API/UI without
creating events; migration must already have been applied. Shared infrastructure
remains running after `make demo-down`.

For a standalone binary, set `EVENTRELAY_API_URL`, `EVENTRELAY_ADMIN_TOKEN` and
optionally `DEMO_UI_ADDR` (default `:8083`). Compose sets the API URL to
`http://api:8080` and maps the existing `.env` `ADMIN_TOKEN` to the UI token.

## Pages and data

- `/`: six current state counts and latest 10 events. The Total Events
  card sums the states; the API's `received` field counts only that state.
- `/events`: provider, status, event type filters; 25 items with cursor navigation.
- `/events/{id}`: metadata, attempts, terminal timestamps, conflicts, replay audit,
  collapsed JSON payload and DLQ Replay confirmation with a required reason.

The read-only `GET /v1/admin/summary` uses `GROUP BY status` under existing Admin
authentication. Timeline times are UTC and come from database records. The UI
does not invent Redis publication or commit timestamps or historical retry delays.
`next_attempt_at` is shown only for the current scheduled retry. Core semantics
and the existing 17 integration scenarios remain unchanged.

## Security

This is a trusted local demo interface without login. Anyone who can reach it
can view events and request Replay; default Compose binds only loopback.
The BFF injects the token, refuses upstream redirects and uses a five-second
timeout. Errors never echo upstream response bodies. HTML templates escape
payloads and messages. Replay requires confirmation, a nonempty reason, random
CSRF cookie/form pair and matching Origin. Cookie is HttpOnly, SameSite=Strict
and Secure on direct HTTPS. CSP restricts scripts/forms to this origin. Native
dialog supports keyboard focus, Escape and Cancel. Logs contain request ID,
route, status, elapsed time and upstream status, without secrets or payloads.

`/health/live` checks the process; `/health/ready` calls authenticated Admin summary.
UI has no MySQL or Redis clients. Static resources are embedded in the Go binary.

## Verification

```sh
make check
make demo-down  # release shared Demo ports before core integration
make integration
make demo
make demo-ui-smoke
make package
```

Unit tests cover token injection, parsing, 401/409/5xx, timeout, redirect refusal,
page rendering, escaping, conditional Replay and CSRF. `TestSmoke` traverses real
HTTP test servers with a fake Admin API. The independent live smoke uses the
running stack to create a permanent-failure event, Replay through UI, and verify
processed cycle 2. It temporarily changes Mock Sink mode; use an idle demo stack.

Templates and assets are in `internal/demoui`; screenshot files are in
`docs/images`. Both are included in the public package.
