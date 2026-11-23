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

Verify it's running:

```sh
# Health check
curl -s http://localhost:8080/health | jq

# List seeded endpoints
curl -s http://localhost:8080/v1/endpoints | jq

# List seeded deliveries
curl -s http://localhost:8080/v1/deliveries | jq

# Single delivery lookup
curl -s http://localhost:8080/v1/deliveries/del-b-1 | jq
```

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
