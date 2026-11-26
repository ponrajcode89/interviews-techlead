# Multi-Tenant Webhook Dispatcher — Interview Project

### Background
Sinch delivers outbound event webhooks (e.g., Conversation API events and delivery reports) to thousands of customer endpoints at peak load. Some customers have 30-second timeouts, return `429 Retry-After`, or go dark for hours, while healthy tenants expect sub-second delivery and per-conversation ordering.

Node.js / TypeScript 7 / Express service bootstrapped for Part 2.

## Quick Start

```sh
chmod +x ./scripts/start.sh
./scripts/start.sh
```

Installs `mprocs` with Homebrew when it is not already on `PATH` (and runs `pnpm install` if `node_modules` is missing), then starts `mprocs` from the project root.

`mprocs.yaml` starts:
- `app` — runs `pnpm run dev` (`tsx watch src/server.ts`) on port `8080`
- `tests` — runs `pnpm run typecheck && pnpm test` on start and stays up (press `Enter` in the pane or `r` in `mprocs` to re-run)
- `shell` — interactive terminal

### Quick Sanity Check

Verify it's running. `/health` is open; everything under `/v1` needs an API key (`X-API-Key` header). Outside production the server falls back to the dev key `dev-api-key` when `API_KEYS` is not set (and logs a warning); with `NODE_ENV=production` it refuses to start without `API_KEYS`.

```sh
export API_KEYS=my-secret-key   # comma-separated list; several keys allow rotation
export KEY=${API_KEYS:-dev-api-key}

# Health check
curl -s http://localhost:8080/health | jq

# List seeded endpoints
curl -s -H "X-API-Key: $KEY" http://localhost:8080/v1/endpoints | jq

# List seeded deliveries
curl -s -H "X-API-Key: $KEY" http://localhost:8080/v1/deliveries | jq

# Single delivery lookup
curl -s -H "X-API-Key: $KEY" http://localhost:8080/v1/deliveries/del-b-1 | jq
```

---

## System Design

### Architecture

```mermaid
flowchart LR
    Client["Event producer"] -->|"POST /v1/deliveries<br/>Idempotency-Key, X-Correlation-Id"| API["Express API<br/>(src/app.ts)"]
    API -->|"createIdempotent"| Store[("InMemoryStore<br/>endpoints / deliveries /<br/>idempotency index / DLQ")]

    subgraph Dispatcher["Dispatcher (src/dispatcher/dispatcher.ts)"]
        direction TB
        Tick["poll tick (100ms) +<br/>re-tick on job completion"]
        W1["worker-1<br/>2 slots"]
        W2["worker-2<br/>2 slots"]
        W3["worker-3<br/>2 slots"]
        Tick --> W1 & W2 & W3
    end

    W1 & W2 & W3 -->|"claimDue (atomic lease)"| Store
    W1 & W2 & W3 -->|"send + AbortSignal timeout"| Http["WebhookHttpClient<br/>(stub)"]
    Http --> Cust["Customer endpoints"]
    W1 & W2 & W3 -->|"finishAttempt (fenced)<br/>recordEndpointResult"| Store
    Store -->|"max attempts / non-retryable"| DLQ[("Dead letter queue")]
```

- **API** accepts deliveries and returns `202` immediately; delivery is asynchronous.
- **Store** is the single source of truth and the only shared state. Workers hold no state besides an in-flight counter, so any isolation rule that lives in the store applies to *all* workers and jobs (a slow tenant or dead endpoint can't be "owned" by a worker and block it).
- **Dispatcher** is a pull-based pool: 3 workers × 2 slots = **max 6 concurrent jobs**. Each tick, every worker asks the store for as many due deliveries as it has free slots. Everything is single-process and the claim is a synchronous check-and-set, so two workers can never lease the same delivery.

### Delivery lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /v1/deliveries (202)
    PENDING --> IN_FLIGHT: claimDue (lease + attemptCount++)
    IN_FLIGHT --> DELIVERED: 2xx
    IN_FLIGHT --> PENDING: retryable failure and attempts < 5<br/>(nextAttemptAt = backoff / Retry-After)
    IN_FLIGHT --> DEAD_LETTERED: attempts = 5, non-retryable 4xx,<br/>or endpoint missing
    IN_FLIGHT --> IN_FLIGHT: lease expired (crashed worker) -> reclaimed
    DELIVERED --> [*]
    DEAD_LETTERED --> [*]: written to DLQ
```

### Request flow (one attempt)

1. `claimDue` picks due deliveries and leases them to a worker (`leaseOwner`, `leaseUntil`, `version++`).
2. The worker enters a correlation context (`correlationId`, `deliveryId`, `workerId`, `attempt`) and calls the client with `Idempotency-Key` (= delivery id), `X-Correlation-Id` and an `AbortSignal`.
3. The outcome feeds the **endpoint circuit breaker** (`recordEndpointResult`) and the **fenced** `finishAttempt`, which only applies if the worker still holds the lease it claimed with (same owner + version). A stale worker's late result is ignored.

### Reliability and isolation features

| Concern | Mechanism | Where |
|---|---|---|
| **Idempotent creation** | `Idempotency-Key` header (required), scoped per tenant, with a request fingerprint. Replay returns the original delivery (`200`, `Idempotent-Replayed: true`); same key + different body returns `422`. | `createIdempotent` |
| **No duplicate dispatch** | Atomic lease on claim; fenced write on completion; expired leases are reclaimed. | `claimDue`, `finishAttempt` |
| **Duplicate delivery to receivers** | Delivery is at-least-once. Every attempt carries a stable `Idempotency-Key` (the delivery id) so receivers can dedupe. | `SendContext` |
| **Per-conversation ordering** | Only the oldest unfinished delivery of a `(tenant, conversation)` is claimable. | `claimDue` |
| **Tenant isolation** | At most `maxInFlightPerTenant` (default 4 of 6) in-flight jobs per tenant across all workers; free slots go to the tenant with the fewest in-flight jobs. | `claimDue` |
| **Circuit breaker (per endpoint)** | State lives on the endpoint record. `CLOSED -> CIRCUIT_OPEN` after 5 consecutive failures; open for 30s; then `HALF_OPEN` admits exactly one probe; probe success closes, failure re-opens. Deliveries to an open endpoint are skipped at claim time, so they use no slot and burn no attempt. | `recordEndpointResult`, `claimDue` |
| **Timeouts** | 10s per attempt; on expiry the request is aborted (`AbortSignal`) and treated as a retryable failure. `leaseMs` (30s) must exceed the timeout (validated at startup). | `sendWithTimeout` |
| **Retries** | 5 attempts in total. Backoff is exponential (1s base, 60s cap) with ±20% jitter; `429` honours `Retry-After`. | `Dispatcher` |
| **Dead letter queue** | After the 5th failed attempt, a non-retryable response (4xx other than 408/429), or a missing endpoint, the delivery becomes `DEAD_LETTERED` and a DLQ record (reason, last error, attempts, correlation id, timestamp) is written in the same atomic step as the status change. | `finishAttempt`, `listDeadLetters` |
| **Observability** | `X-Correlation-Id` is accepted if well-formed (otherwise generated), echoed on responses, stored on the delivery and propagated through `AsyncLocalStorage` to every JSON log line and outbound request across all retries. | `src/observability/` |
| **API security** | `/v1/*` requires `X-API-Key` matching one of `API_KEYS` (comma-separated, supports rotation). Keys are compared as SHA-256 digests with `timingSafeEqual`; missing/invalid keys get `401` + `WWW-Authenticate`, are logged as `auth.rejected` (never with the key), and auth runs before body parsing. Bodies are capped at 256kb; malformed JSON returns `400`. `/health` stays open. | `src/security/apiKey.ts` |
| **Logging** | Structured JSON, one line per event: `ts`, `level`, `service`, `event`, correlation fields and event data. `LOG_LEVEL=debug\|info\|warn\|error\|silent` (default `info`); sensitive keys (`authorization`, `api-key`, `token`, `password`, ...) are redacted; HTTP requests log at `info`/`warn`/`error` by status (`/health` at `debug`). | `src/observability/logger.ts` |
| **Scalable queue scan** | Unfinished deliveries are indexed per `(tenant, conversation)` in ordered in-memory queues. `claimDue` visits only each active conversation's head, so cost is O(active conversations), independent of completed history; in-flight counters per tenant/endpoint come from the same pass. | `InMemoryStore.queues` |

**Circuit breaker outcome classification**

| Result | Breaker effect |
|---|---|
| Timeout, network error, `5xx`, `408` | failure |
| `429` | neutral (backpressure, not unhealthiness; handled by `Retry-After`) |
| `2xx`, other `4xx` | success (endpoint is reachable) |

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> CIRCUIT_OPEN: 5 consecutive failures
    CIRCUIT_OPEN --> HALF_OPEN: cooldown (30s) elapsed
    HALF_OPEN --> CLOSED: probe succeeds
    HALF_OPEN --> CIRCUIT_OPEN: probe fails
```

### Data model (`src/domain/types.ts`)

- `WebhookEndpoint`: `id`, `tenantId`, `url`, `state`, `consecutiveFailures`, `circuitOpenUntil`.
- `Delivery`: `id`, `endpointId`, `tenantId`, `conversationId`, `payload`, `status`, `attemptCount`, `nextAttemptAt`, lease fields (`leaseOwner`, `leaseUntil`, `version`), `idempotencyKey`, `correlationId`, `lastError`, timestamps.
- `DeadLetter`: `deliveryId`, `tenantId`, `endpointId`, `conversationId`, `payload`, `reason` (`MAX_ATTEMPTS_EXCEEDED` | `NON_RETRYABLE` | `ENDPOINT_NOT_FOUND`), `lastError`, `attemptCount`, `correlationId`, `deadLetteredAt`.

### Configuration (`DispatcherOptions`)

| Option | Default | Meaning |
|---|---|---|
| `workers` / `concurrencyPerWorker` | `3` / `2` | Pool size (max 6 in flight) |
| `pollIntervalMs` | `100` | Claim poll interval |
| `attemptTimeoutMs` | `10000` | Per-attempt timeout (aborts the request) |
| `leaseMs` | `30000` | Lease duration; must exceed `attemptTimeoutMs` |
| `maxAttempts` | `5` | Attempts before dead-lettering |
| `baseBackoffMs` / `maxBackoffMs` | `1000` / `60000` | Exponential backoff bounds (±20% jitter) |
| `circuitFailureThreshold` | `5` | Consecutive failures that open an endpoint's circuit |
| `circuitOpenMs` | `30000` | Open duration before the half-open probe |
| `maxInFlightPerTenant` | `4` | Tenant concurrency cap across all workers |

`LOG_LEVEL=silent` mutes logs.

### Trade-offs and known limitations

- **In-memory only**: state is lost on restart and the design is single-process. The lease/fencing/version fields are shaped so the store can move to a database (conditional `UPDATE ... WHERE leaseOwner = ? AND version = ?`) or a queue without changing the dispatcher.
- **At-least-once, not exactly-once**: a timed-out attempt may still have reached the customer; receivers must dedupe on `Idempotency-Key`.
- **Tenant cap is not work-conserving**: a lone tenant is limited to 4 of 6 slots even when others are idle (simple, predictable fairness; tune `maxInFlightPerTenant`).
- **Head-of-line blocking per conversation**: a retrying delivery delays later ones in the *same* conversation (required for ordering) but never other conversations.
- **`429` consumes an attempt** and only delays that delivery; there is no endpoint-wide rate-limit pause.
- **DLQ** is a store-level collection (`listDeadLetters`, `getDeadLetter`); there is no HTTP API or replay/requeue yet.
- `claimDue` scans only the heads of active conversations (see the queue index above); a real store would index by `(status, nextAttemptAt)`.
- **API key auth is coarse**: keys are not tied to a tenant, so any valid key can read and create deliveries for every tenant, and there is no per-key rate limit.

---

## API and Dispatcher Usage

```sh
# Create a delivery (idempotent; repeat the same call and you get the original back with 200)
curl -s -i -X POST http://localhost:8080/v1/deliveries \
  -H "X-API-Key: $KEY" \
  -H 'content-type: application/json' -H 'Idempotency-Key: order-42' -H 'X-Correlation-Id: demo-1' \
  -d '{"endpointId":"ep-tenant-b-healthy","conversationId":"conv-1","payload":{"event":"MESSAGE_SENT"}}'

# Watch lifecycle and endpoint circuit state
curl -s -H "X-API-Key: $KEY" http://localhost:8080/v1/deliveries | jq
curl -s -H "X-API-Key: $KEY" http://localhost:8080/v1/endpoints | jq
```

Server logs are JSON lines; filter on one request end to end with the correlation id, e.g. `grep demo-1`. Useful events: `delivery.accepted`, `delivery.idempotent_replay`, `delivery.attempt_started`, `delivery.delivered`, `delivery.retry_scheduled`, `delivery.dead_lettered`, `delivery.stale_lease_ignored`, `circuit.state_changed`.

Try the failure paths with the seeded endpoints: `ep-tenant-a-fail` (always `500`) gets 5 attempts with backoff (about 15s), trips its circuit on the 5th failure and the delivery lands in the DLQ, while `ep-tenant-b-healthy` keeps delivering; `ep-tenant-a-slow` ties up at most 4 slots.

### Tests

`pnpm test` covers worker concurrency (≤2 per worker, ≤6 total), no duplicate dispatch and lease fencing, conversation ordering, retries and `Retry-After`, the 5-attempt DLQ path, timeout abort, circuit breaker lifecycle and isolation, tenant cap, an end-to-end scenario (3 workers × 2 slots pulling from the queue, endpoint-level breaker, 5 attempts then DLQ), the queue index, idempotent `POST`, correlation propagation, API key auth (missing/invalid/rotated keys, key never logged), and logger level filtering and redaction.

---

## Pre-Seeded Endpoints (`src/store/inMemoryStore.ts`)

| Endpoint ID | Tenant | URL | Use For |
|---|---|---|---|
| `ep-tenant-a-slow` | `tenant-a` | `.../webhooks/slow` | Noisy slow neighbor (2s delay, `504`) |
| `ep-tenant-a-fail` | `tenant-a` | `.../webhooks/fail-500` | Failing endpoint (`500`) / circuit breaker trip |
| `ep-tenant-b-healthy` | `tenant-b` | `.../webhooks/ok` | Healthy tenant baseline (`200`, ~15ms) |
| `ep-tenant-c-ratelimit` | `tenant-c` | `.../webhooks/rate-limit` | Rate-limited endpoint (`429`, `retryAfterSeconds: 5`) |

## Stub `WebhookHttpClient` Behavior
`StubWebhookHttpClient` simulates slow/flaky customer webhook targets without outbound network calls:
- URLs containing `slow` or `timeout` delay `2000ms` and return `504`.
- URLs containing `fail-500` delay `25ms` and return `500`.
- URLs containing `rate-limit` delay `20ms` and return `429` with `retryAfterSeconds: 5`.
- All other URLs delay `15ms` and return `200`.
