# EventRelay verification guide

## Fast local checks

Run the deterministic checks first:

```bash
make check
```

This runs formatting, the full Go test suite, the race detector and `go vet`.

## Compose integration suite

The integration suite requires a running Docker daemon and the usual `curl`,
`jq`, `openssl` and `xxd` commands:

```bash
make integration
```

The script uses a separate Compose project and `.env.integration.example`.
It starts from clean integration-only MySQL and Redis volumes, leaves shared
development volumes alone, and removes the integration containers and volumes
when it exits. On failure it prints the service logs before cleanup.

If eventrelay-go:integration was built from the current sources, reuse it with the following command.

```bash
INTEGRATION_NO_BUILD=1 make integration
```

The default `make integration` path still builds the images.

The suite verifies:

1. duplicate ingress and same-ID payload conflict recording;
2. fifty concurrent duplicate requests creating one durable Event;
3. durable ingress while Redis is unavailable;
4. MySQL Outbox recovery after Redis Stream loss;
5. a stale terminal delivery rejected without a new Attempt;
6. pointer repair with two concurrent Dispatchers;
7. a stale same-cycle delivery ACKed without a new Attempt;
8. processing lease expiry at `MAX_ATTEMPTS` and DLQ transition;
9. a normal `500 -> retry -> 500 -> retry -> 200` chain;
10. replay after a failed downstream request, including a new cycle;
11. publisher restart recovery;
12. claim timeout recovery after a pre-XADD crash window;
13. XADD-before-finalize recovery with one downstream business effect;
14. Publisher transition fencing after a Worker claim;
15. concurrent Dispatcher claims;
16. Reconciler repair when the current Outbox is missing; and
17. liveness plus API/Dispatcher/Worker process-local metrics endpoints.

The CI workflow runs the deterministic checks first and the Compose suite only
after they pass.

The Publisher crash-window cases use two integration-only environment
overrides (`PUBLISHER_TEST_PAUSE_AFTER_CLAIM` and
`PUBLISHER_TEST_PAUSE_AFTER_XADD`). Both default to zero and are not part of
the normal runtime configuration.
