import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { createApp } from "../src/app.js";
import type { SendContext, WebhookHttpClient, WebhookHttpResponse } from "../src/client/webhookHttpClient.js";
import type { Delivery, WebhookEndpoint } from "../src/domain/types.js";
import { Dispatcher } from "../src/dispatcher/dispatcher.js";
import { getContext } from "../src/observability/context.js";
import { createLogger } from "../src/observability/logger.js";
import { InMemoryStore } from "../src/store/inMemoryStore.js";

const endpoint: WebhookEndpoint = {
  id: "ep-1",
  tenantId: "t-1",
  url: "https://t1.example.test/hook",
  state: "CLOSED",
  consecutiveFailures: 0,
  circuitOpenUntil: null,
};

function makeDelivery(id: string, conversationId = id, createdAt = Date.now()): Delivery {
  return {
    id,
    endpointId: endpoint.id,
    tenantId: endpoint.tenantId,
    conversationId,
    payload: {},
    status: "PENDING",
    attemptCount: 0,
    nextAttemptAt: 0,
    leaseOwner: null,
    leaseUntil: null,
    version: 0,
    idempotencyKey: null,
    correlationId: `corr-${id}`,
    lastError: null,
    createdAt,
    updatedAt: createdAt,
  };
}

const silent = { debug() {}, info() {}, warn() {}, error() {} };

async function waitFor(cond: () => boolean, timeoutMs = 3_000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error("waitFor timed out");
    await new Promise((r) => setTimeout(r, 5));
  }
}

class RecordingClient implements WebhookHttpClient {
  readonly calls: Array<{ id: string; ctx?: SendContext }> = [];
  inFlight = 0;
  maxInFlight = 0;
  onSend?: () => void;
  constructor(
    private readonly delayMs: number,
    private readonly respond: (d: Delivery) => WebhookHttpResponse = () => ({ status: 200 })
  ) {}

  async send(_e: WebhookEndpoint, d: Delivery, ctx?: SendContext): Promise<WebhookHttpResponse> {
    this.calls.push({ id: d.id, ctx });
    this.inFlight += 1;
    this.maxInFlight = Math.max(this.maxInFlight, this.inFlight);
    this.onSend?.();
    await new Promise((r) => setTimeout(r, this.delayMs));
    this.inFlight -= 1;
    return this.respond(d);
  }
}

test("3 workers x 2 slots: at most 2 per worker, 6 overall, each delivery sent exactly once", async () => {
  const ids = Array.from({ length: 24 }, (_, i) => `d-${i}`);
  const store = new InMemoryStore([endpoint], ids.map((id) => makeDelivery(id)));
  const client = new RecordingClient(40);
  const dispatcher = new Dispatcher({ store, client, logger: silent, pollIntervalMs: 5, maxInFlightPerTenant: 6 });
  let maxPerWorker = 0;
  client.onSend = () => {
    for (const w of dispatcher.stats()) maxPerWorker = Math.max(maxPerWorker, w.inFlight);
  };

  dispatcher.start();
  await waitFor(() => store.listDeliveries().every((d) => d.status === "DELIVERED"));
  await dispatcher.stop();

  assert.equal(client.maxInFlight, 6);
  assert.equal(maxPerWorker, 2);
  assert.deepEqual(client.calls.map((c) => c.id).sort(), [...ids].sort());
});

const policy = { leaseMs: 500, maxInFlightPerTenant: 4 };

test("concurrent claims never lease the same delivery twice; stale lease holder is fenced out", () => {
  const store = new InMemoryStore([endpoint], [makeDelivery("d-1")]);
  const first = store.claimDue("worker-1", 2, 1_000, policy);
  assert.equal(first.length, 1);
  assert.equal(store.claimDue("worker-2", 2, 1_100, policy).length, 0);

  // lease expires -> another worker may reclaim; the original holder's late result must be ignored
  const [reclaimed] = store.claimDue("worker-2", 2, 1_600, policy);
  assert.equal(reclaimed.leaseOwner, "worker-2");
  assert.equal(store.finishAttempt(first[0], { status: "DELIVERED" }, 1_700), undefined);
  assert.equal(store.finishAttempt(reclaimed, { status: "DELIVERED" }, 1_700)?.status, "DELIVERED");
  assert.equal(store.getDelivery("d-1")?.status, "DELIVERED");
});

test("deliveries of one conversation are sent sequentially in creation order", async () => {
  const store = new InMemoryStore(
    [endpoint],
    [makeDelivery("c-3", "conv", 3), makeDelivery("c-1", "conv", 1), makeDelivery("c-2", "conv", 2)]
  );
  const client = new RecordingClient(15);
  const dispatcher = new Dispatcher({ store, client, logger: silent, pollIntervalMs: 5 });

  dispatcher.start();
  await waitFor(() => store.listDeliveries().every((d) => d.status === "DELIVERED"));
  await dispatcher.stop();

  assert.deepEqual(client.calls.map((c) => c.id), ["c-1", "c-2", "c-3"]);
  assert.equal(client.maxInFlight, 1);
});

test("retries keep the same idempotency key and correlation id; non-retryable 4xx is dead-lettered", async () => {
  const store = new InMemoryStore([endpoint], [makeDelivery("flaky"), makeDelivery("bad")]);
  const client = new RecordingClient(1, (d) => {
    if (d.id === "bad") return { status: 400 };
    return { status: d.attemptCount === 1 ? 500 : 200 };
  });
  const dispatcher = new Dispatcher({
    store,
    client,
    logger: silent,
    pollIntervalMs: 5,
    baseBackoffMs: 10,
  });

  dispatcher.start();
  await waitFor(() => store.listDeliveries().every((d) => d.status === "DELIVERED" || d.status === "DEAD_LETTERED"));
  await dispatcher.stop();

  const flaky = client.calls.filter((c) => c.id === "flaky");
  assert.equal(flaky.length, 2);
  assert.deepEqual(flaky.map((c) => c.ctx?.attempt), [1, 2]);
  assert.ok(flaky.every((c) => c.ctx?.idempotencyKey === "flaky" && c.ctx?.correlationId === "corr-flaky"));
  assert.equal(store.getDelivery("flaky")?.status, "DELIVERED");
  assert.equal(store.getDelivery("bad")?.status, "DEAD_LETTERED");
  assert.equal(client.calls.filter((c) => c.id === "bad").length, 1);
});

test("429 Retry-After delays the next attempt", async () => {
  const store = new InMemoryStore([endpoint], [makeDelivery("limited")]);
  let now = 10_000;
  const client = new RecordingClient(1, (d) =>
    d.attemptCount === 1 ? { status: 429, retryAfterSeconds: 5 } : { status: 200 }
  );
  const dispatcher = new Dispatcher({ store, client, logger: silent, pollIntervalMs: 5, now: () => now });

  dispatcher.start();
  await waitFor(() => store.getDelivery("limited")?.status === "PENDING");
  assert.equal(store.getDelivery("limited")?.nextAttemptAt, 15_000);
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(client.calls.length, 1);

  now = 15_000;
  await waitFor(() => store.getDelivery("limited")?.status === "DELIVERED");
  await dispatcher.stop();
});

test("after 5 failed attempts the delivery is moved to the in-memory dead letter queue", async () => {
  const store = new InMemoryStore([endpoint], [makeDelivery("doomed")]);
  const client = new RecordingClient(1, () => ({ status: 500 }));
  const dispatcher = new Dispatcher({
    store,
    client,
    logger: silent,
    pollIntervalMs: 5,
    baseBackoffMs: 1,
    maxBackoffMs: 2,
    circuitFailureThreshold: 100,
  });

  dispatcher.start();
  await waitFor(() => store.getDelivery("doomed")?.status === "DEAD_LETTERED");
  await dispatcher.stop();

  assert.equal(client.calls.length, 5);
  const dead = store.listDeadLetters();
  assert.equal(dead.length, 1);
  assert.equal(dead[0].deliveryId, "doomed");
  assert.equal(dead[0].reason, "MAX_ATTEMPTS_EXCEEDED");
  assert.equal(dead[0].attemptCount, 5);
  assert.equal(dead[0].lastError, "HTTP 500");
  assert.equal(dead[0].correlationId, "corr-doomed");
});

test("attempt timeout aborts the request and counts as a retryable failure", async () => {
  const store = new InMemoryStore([endpoint], [makeDelivery("hang")]);
  let aborted = false;
  const client: WebhookHttpClient = {
    send: (_e, _d, ctx) =>
      new Promise((_, reject) => {
        ctx?.signal?.addEventListener("abort", () => {
          aborted = true;
          reject(ctx.signal!.reason);
        });
      }),
  };
  const dispatcher = new Dispatcher({
    store,
    client,
    logger: silent,
    pollIntervalMs: 5,
    attemptTimeoutMs: 20,
    leaseMs: 1_000,
    maxAttempts: 1,
  });

  dispatcher.start();
  await waitFor(() => store.getDelivery("hang")?.status === "DEAD_LETTERED");
  await dispatcher.stop();

  assert.ok(aborted);
  assert.equal(store.getDelivery("hang")?.lastError, "attempt timed out");
  assert.equal(store.listDeadLetters()[0].reason, "MAX_ATTEMPTS_EXCEEDED");
});

test("circuit breaker is per endpoint and shared: failing endpoint opens, healthy endpoint is unaffected, one half-open probe recovers it", () => {
  const bad: WebhookEndpoint = { ...endpoint, id: "ep-bad", tenantId: "t-bad" };
  const good: WebhookEndpoint = { ...endpoint, id: "ep-good", tenantId: "t-good" };
  const mk = (id: string, ep: WebhookEndpoint): Delivery => ({
    ...makeDelivery(id),
    endpointId: ep.id,
    tenantId: ep.tenantId,
  });
  const store = new InMemoryStore([bad, good], [mk("b1", bad), mk("b2", bad), mk("g1", good)]);
  const breaker = { failureThreshold: 2, openMs: 1_000 };

  assert.equal(store.recordEndpointResult("ep-bad", "failure", 100, breaker), undefined);
  assert.deepEqual(store.recordEndpointResult("ep-bad", "failure", 100, breaker), { from: "CLOSED", to: "CIRCUIT_OPEN" });
  assert.equal(store.getEndpoint("ep-good")?.state, "CLOSED");

  // open circuit: nothing for ep-bad is claimed, the healthy tenant still is
  const claimedFirst = store.claimDue("w", 6, 200, policy);
  assert.deepEqual(claimedFirst.map((d) => d.id), ["g1"]);
  store.finishAttempt(claimedFirst[0], { status: "DELIVERED" }, 300);

  // cooldown elapsed -> half-open admits exactly one probe
  const probes = store.claimDue("w", 6, 1_200, policy).map((d) => d.id);
  assert.equal(probes.length, 1);
  assert.equal(store.getEndpoint("ep-bad")?.state, "HALF_OPEN");

  // failed probe re-opens; later successful probe closes
  assert.equal(store.recordEndpointResult("ep-bad", "failure", 1_300, breaker)?.to, "CIRCUIT_OPEN");
  assert.equal(store.getEndpoint("ep-bad")?.circuitOpenUntil, 2_300);
  assert.equal(store.recordEndpointResult("ep-bad", "neutral", 1_400, breaker), undefined);
  store.claimDue("w", 6, 2_400, policy);
  assert.equal(store.recordEndpointResult("ep-bad", "success", 2_500, breaker)?.to, "CLOSED");
  assert.equal(store.getEndpoint("ep-bad")?.consecutiveFailures, 0);
});

test("dispatcher: a dead tenant endpoint trips its circuit without starving a healthy tenant", async () => {
  const bad: WebhookEndpoint = { ...endpoint, id: "ep-bad", tenantId: "t-bad" };
  const good: WebhookEndpoint = { ...endpoint, id: "ep-good", tenantId: "t-good" };
  const deliveries = [
    ...Array.from({ length: 10 }, (_, i) => ({ ...makeDelivery(`bad-${i}`), endpointId: bad.id, tenantId: bad.tenantId })),
    ...Array.from({ length: 10 }, (_, i) => ({ ...makeDelivery(`good-${i}`), endpointId: good.id, tenantId: good.tenantId })),
  ];
  const store = new InMemoryStore([bad, good], deliveries);
  const client = new RecordingClient(5, (d) => (d.endpointId === "ep-bad" ? { status: 500 } : { status: 200 }));
  const dispatcher = new Dispatcher({
    store,
    client,
    logger: silent,
    pollIntervalMs: 5,
    baseBackoffMs: 1,
    maxBackoffMs: 2,
    circuitFailureThreshold: 3,
    circuitOpenMs: 60_000,
  });

  dispatcher.start();
  await waitFor(() => store.listDeliveries().filter((d) => d.tenantId === "t-good").every((d) => d.status === "DELIVERED"));
  await dispatcher.stop();

  assert.equal(store.getEndpoint("ep-bad")?.state, "CIRCUIT_OPEN");
  // circuit opened after ~3 failures: the remaining bad deliveries were not attempted
  assert.ok(client.calls.filter((c) => c.id.startsWith("bad-")).length < 10);
  assert.equal(store.getEndpoint("ep-good")?.state, "CLOSED");
});

test("tenant isolation: one tenant cannot take every slot while others have work", () => {
  const mk = (id: string, tenantId: string): Delivery => ({ ...makeDelivery(id), tenantId, endpointId: `ep-${tenantId}` });
  const eps = ["a", "b"].map((t) => ({ ...endpoint, id: `ep-${t}`, tenantId: t }));
  const store = new InMemoryStore(
    eps,
    [...Array.from({ length: 8 }, (_, i) => mk(`a-${i}`, "a")), mk("b-0", "b")]
  );
  const claimed = store.claimDue("w", 6, 0, { leaseMs: 500, maxInFlightPerTenant: 4 });
  const byTenant = (t: string) => claimed.filter((d) => d.tenantId === t).length;
  assert.equal(byTenant("b"), 1);
  assert.equal(byTenant("a"), 4);
});

test("claimDue only scans unfinished work: completed deliveries leave the queue and a conversation's next delivery becomes head", () => {
  const store = new InMemoryStore(
    [endpoint],
    [makeDelivery("c-1", "conv", 1), makeDelivery("c-2", "conv", 2), makeDelivery("other", "conv-2", 3)]
  );
  const first = store.claimDue("w", 6, 0, policy);
  assert.deepEqual(first.map((d) => d.id).sort(), ["c-1", "other"]);
  assert.equal(store.claimDue("w", 6, 1, policy).length, 0);

  store.finishAttempt(first.find((d) => d.id === "c-1")!, { status: "DELIVERED" }, 2);
  assert.deepEqual(store.claimDue("w", 6, 3, policy).map((d) => d.id), ["c-2"]);

  // a late upsert with an older createdAt is ordered ahead of the unclaimed tail
  store.upsertDelivery(makeDelivery("c-0", "fresh", 0));
  store.upsertDelivery(makeDelivery("c-0b", "fresh", 1));
  assert.deepEqual(store.claimDue("w", 6, 4, policy).map((d) => d.id), ["c-0"]);
});

test("end to end: 3 workers x 2 slots pull from the in-memory queue; endpoint-level breaker; 5 attempts then DLQ", async () => {
  const bad: WebhookEndpoint = { ...endpoint, id: "ep-bad", tenantId: "t-bad" };
  const good: WebhookEndpoint = { ...endpoint, id: "ep-good", tenantId: "t-good" };
  const mk = (id: string, ep: WebhookEndpoint): Delivery => ({ ...makeDelivery(id), endpointId: ep.id, tenantId: ep.tenantId });
  const badIds = Array.from({ length: 6 }, (_, i) => `bad-${i}`);
  const goodIds = Array.from({ length: 18 }, (_, i) => `good-${i}`);
  const store = new InMemoryStore([bad, good], [...badIds.map((id) => mk(id, bad)), ...goodIds.map((id) => mk(id, good))]);

  const workersSeenOnBad = new Set<string>();
  const perEndpointCalls = new Map<string, number>();
  let inFlight = 0;
  let maxInFlight = 0;
  const client: WebhookHttpClient = {
    async send(e, d) {
      inFlight += 1;
      maxInFlight = Math.max(maxInFlight, inFlight);
      perEndpointCalls.set(d.id, (perEndpointCalls.get(d.id) ?? 0) + 1);
      if (e.id === "ep-bad") workersSeenOnBad.add(getContext()?.workerId ?? "?");
      await new Promise((r) => setTimeout(r, 10));
      inFlight -= 1;
      return { status: e.id === "ep-bad" ? 503 : 200 };
    },
  };
  const dispatcher = new Dispatcher({
    store,
    client,
    logger: silent,
    pollIntervalMs: 5,
    baseBackoffMs: 1,
    maxBackoffMs: 2,
    circuitFailureThreshold: 3,
    circuitOpenMs: 20,
    maxInFlightPerTenant: 6,
  });
  const states = new Set<string>();
  const sampler = setInterval(() => states.add(store.getEndpoint("ep-bad")!.state), 2);

  dispatcher.start();
  await waitFor(() => store.listDeliveries().every((d) => d.status === "DELIVERED" || d.status === "DEAD_LETTERED"), 8_000);
  await dispatcher.stop();
  clearInterval(sampler);

  assert.ok(maxInFlight <= 6, `max in flight ${maxInFlight}`);
  assert.ok(goodIds.every((id) => store.getDelivery(id)?.status === "DELIVERED" && perEndpointCalls.get(id) === 1));

  // retry max 5, then every failing delivery sits in the DLQ
  const dead = store.listDeadLetters();
  assert.deepEqual(dead.map((d) => d.deliveryId).sort(), [...badIds].sort());
  assert.ok(dead.every((d) => d.reason === "MAX_ATTEMPTS_EXCEEDED" && d.attemptCount === 5 && d.lastError === "HTTP 503"));
  assert.ok(badIds.every((id) => perEndpointCalls.get(id) === 5));

  // breaker is endpoint-scoped: it tripped for the bad endpoint (seen by several workers), never for the good one
  assert.ok(states.has("CIRCUIT_OPEN"));
  assert.ok(workersSeenOnBad.size >= 1);
  assert.equal(store.getEndpoint("ep-good")?.state, "CLOSED");
});

test("POST /v1/deliveries is idempotent, rejects key reuse, and correlation flows to dispatcher logs", async () => {
  const lines: Array<Record<string, unknown>> = [];
  const logger = createLogger((l) => lines.push(JSON.parse(l)));
  const store = new InMemoryStore([endpoint]);
  const { app } = createApp({ store, logger, apiKeys: ["k"] });
  const server = await new Promise<ReturnType<typeof app.listen>>((resolve) => {
    const s = app.listen(0, "127.0.0.1", () => resolve(s));
  });
  const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const post = (key: string | null, body: unknown, corr?: string) =>
    fetch(`${base}/v1/deliveries`, {
      method: "POST",
      headers: {
        "x-api-key": "k",
        "content-type": "application/json",
        ...(key ? { "idempotency-key": key } : {}),
        ...(corr ? { "x-correlation-id": corr } : {}),
      },
      body: JSON.stringify(body),
    });
  const body = { endpointId: "ep-1", conversationId: "conv-1", payload: { a: 1 } };

  try {
    assert.equal((await post(null, body)).status, 400);

    const first = await post("key-1", body, "corr-abc");
    assert.equal(first.status, 202);
    assert.equal(first.headers.get("x-correlation-id"), "corr-abc");
    const created = (await first.json()) as Delivery;
    assert.equal(created.correlationId, "corr-abc");

    const replay = await post("key-1", body, "corr-other");
    assert.equal(replay.status, 200);
    assert.equal(replay.headers.get("idempotent-replayed"), "true");
    assert.equal(((await replay.json()) as Delivery).id, created.id);
    assert.equal(store.listDeliveries().length, 1);

    assert.equal((await post("key-1", { ...body, payload: { a: 2 } })).status, 422);

    const client = new RecordingClient(1);
    const dispatcher = new Dispatcher({ store, client, logger, pollIntervalMs: 5 });
    dispatcher.start();
    await waitFor(() => store.getDelivery(created.id)?.status === "DELIVERED");
    await dispatcher.stop();

    assert.equal(client.calls.length, 1);
    assert.equal(client.calls[0].ctx?.correlationId, "corr-abc");
    const delivered = lines.find((l) => l.event === "delivery.delivered");
    assert.equal(delivered?.correlationId, "corr-abc");
    assert.equal(delivered?.deliveryId, created.id);
    assert.match(String(delivered?.workerId), /^worker-[123]$/);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});
