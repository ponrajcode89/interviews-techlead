import type { DeadLetter, DeadLetterReason, Delivery, EndpointState, WebhookEndpoint } from "../domain/types.js";

export interface ClaimPolicy {
  leaseMs: number;
  /** Tenant isolation: no tenant may hold more than this many in-flight jobs across all workers. */
  maxInFlightPerTenant: number;
}

export interface BreakerPolicy {
  failureThreshold: number;
  openMs: number;
}

export class InMemoryStore {
  private readonly endpoints = new Map<string, WebhookEndpoint>();
  private readonly deliveries = new Map<string, Delivery>();
  private readonly deadLetters = new Map<string, DeadLetter>();
  private readonly idempotency = new Map<string, { fingerprint: string; deliveryId: string }>();
  /** Unfinished deliveries per (tenant, conversation), oldest first; holds the same objects as `deliveries`. */
  private readonly queues = new Map<string, Delivery[]>();

  constructor(
    initialEndpoints: WebhookEndpoint[] = [],
    initialDeliveries: Delivery[] = []
  ) {
    for (const endpoint of initialEndpoints) {
      this.endpoints.set(endpoint.id, { ...endpoint });
    }
    for (const delivery of initialDeliveries) {
      this.putDelivery(delivery);
    }
  }

  private putDelivery(delivery: Delivery): Delivery {
    const previous = this.deliveries.get(delivery.id);
    if (previous) this.untrack(previous);
    const stored = { ...delivery };
    this.deliveries.set(stored.id, stored);
    this.track(stored);
    return stored;
  }

  private static queueKey(d: Delivery): string {
    return `${d.tenantId}:${d.conversationId}`;
  }

  private track(d: Delivery): void {
    if (d.status !== "PENDING" && d.status !== "IN_FLIGHT") return;
    const key = InMemoryStore.queueKey(d);
    const queue = this.queues.get(key) ?? [];
    let i = queue.length;
    while (i > 0 && (queue[i - 1].createdAt > d.createdAt || (queue[i - 1].createdAt === d.createdAt && queue[i - 1].id > d.id))) i--;
    queue.splice(i, 0, d);
    this.queues.set(key, queue);
  }

  private untrack(d: Delivery): void {
    const key = InMemoryStore.queueKey(d);
    const queue = this.queues.get(key);
    if (!queue) return;
    const i = queue.indexOf(d);
    if (i !== -1) queue.splice(i, 1);
    if (queue.length === 0) this.queues.delete(key);
  }

  listEndpoints(): WebhookEndpoint[] {
    return Array.from(this.endpoints.values()).map((e) => ({ ...e }));
  }

  getEndpoint(id: string): WebhookEndpoint | undefined {
    const endpoint = this.endpoints.get(id);
    return endpoint ? { ...endpoint } : undefined;
  }

  upsertEndpoint(endpoint: WebhookEndpoint): void {
    this.endpoints.set(endpoint.id, { ...endpoint });
  }

  listDeliveries(): Delivery[] {
    return Array.from(this.deliveries.values()).map((d) => ({ ...d }));
  }

  getDelivery(id: string): Delivery | undefined {
    const delivery = this.deliveries.get(id);
    return delivery ? { ...delivery } : undefined;
  }

  upsertDelivery(delivery: Delivery): void {
    this.putDelivery(delivery);
  }

  /**
   * Creates a delivery at most once per (tenant, idempotency key). A replay with the same
   * fingerprint returns the original; a different fingerprint is reported as a conflict.
   */
  createIdempotent(
    tenantId: string,
    key: string,
    fingerprint: string,
    build: () => Delivery
  ): { kind: "created" | "replayed"; delivery: Delivery } | { kind: "conflict" } {
    const scoped = `${tenantId}:${key}`;
    const existing = this.idempotency.get(scoped);
    if (existing) {
      if (existing.fingerprint !== fingerprint) return { kind: "conflict" };
      return { kind: "replayed", delivery: { ...this.deliveries.get(existing.deliveryId)! } };
    }
    const delivery = this.putDelivery(build());
    this.idempotency.set(scoped, { fingerprint, deliveryId: delivery.id });
    return { kind: "created", delivery: { ...delivery } };
  }

  /**
   * Atomically leases up to `limit` due deliveries to `workerId` (the check-and-set is synchronous,
   * so concurrent workers can never lease the same delivery). Per-conversation ordering is kept by
   * only ever offering the oldest unfinished delivery of a conversation. A delivery whose lease has
   * expired (crashed worker) becomes claimable again.
   */
  claimDue(workerId: string, limit: number, now: number, policy: ClaimPolicy): Delivery[] {
    if (limit <= 0) return [];

    // Only unfinished deliveries are indexed, and only a conversation's head can be in flight (ordering),
    // so one pass over heads yields both the candidates and the isolation counters: O(active conversations),
    // independent of how many deliveries have already completed.
    const tenantInFlight = new Map<string, number>();
    const busyEndpoints = new Set<string>();
    const byTenant = new Map<string, Delivery[]>();

    for (const ep of this.endpoints.values()) {
      if (ep.state === "CIRCUIT_OPEN" && ep.circuitOpenUntil !== null && ep.circuitOpenUntil <= now) {
        ep.state = "HALF_OPEN";
      }
    }

    for (const queue of this.queues.values()) {
      const d = queue[0];
      const leased = d.status === "IN_FLIGHT" && d.leaseUntil !== null && d.leaseUntil > now;
      if (leased) {
        tenantInFlight.set(d.tenantId, (tenantInFlight.get(d.tenantId) ?? 0) + 1);
        busyEndpoints.add(d.endpointId);
        continue;
      }
      const due = d.status === "IN_FLIGHT" ? true : d.nextAttemptAt <= now;
      // Deliveries to an endpoint with an open circuit are skipped, so they never occupy a slot.
      if (!due || this.endpoints.get(d.endpointId)?.state === "CIRCUIT_OPEN") continue;
      const list = byTenant.get(d.tenantId) ?? [];
      list.push(d);
      byTenant.set(d.tenantId, list);
    }
    for (const list of byTenant.values()) {
      list.sort((a, b) => a.nextAttemptAt - b.nextAttemptAt || a.createdAt - b.createdAt);
    }

    // Fair pick: always serve the tenant with the fewest in-flight jobs, never above its cap.
    // A half-open endpoint admits a single probe delivery.
    const claimable: Delivery[] = [];
    const isProbeBlocked = (d: Delivery) =>
      this.endpoints.get(d.endpointId)?.state === "HALF_OPEN" && busyEndpoints.has(d.endpointId);
    while (claimable.length < limit) {
      let best: { tenant: string; index: number } | undefined;
      for (const [tenant, list] of byTenant) {
        if ((tenantInFlight.get(tenant) ?? 0) >= policy.maxInFlightPerTenant) continue;
        const index = list.findIndex((d) => !isProbeBlocked(d));
        if (index === -1) continue;
        const better =
          !best ||
          (tenantInFlight.get(tenant) ?? 0) < (tenantInFlight.get(best.tenant) ?? 0) ||
          ((tenantInFlight.get(tenant) ?? 0) === (tenantInFlight.get(best.tenant) ?? 0) &&
            list[index].nextAttemptAt < byTenant.get(best.tenant)![best.index].nextAttemptAt);
        if (better) best = { tenant, index };
      }
      if (!best) break;
      const [picked] = byTenant.get(best.tenant)!.splice(best.index, 1);
      tenantInFlight.set(best.tenant, (tenantInFlight.get(best.tenant) ?? 0) + 1);
      busyEndpoints.add(picked.endpointId);
      claimable.push(picked);
    }

    const leaseMs = policy.leaseMs;
    return claimable.map((d) => {
      d.status = "IN_FLIGHT";
      d.leaseOwner = workerId;
      d.leaseUntil = now + leaseMs;
      d.attemptCount += 1;
      d.version += 1;
      d.updatedAt = now;
      return { ...d };
    });
  }

  /**
   * Fenced write: applies `patch` only if the caller still holds the lease it claimed with
   * (same owner and version). A stale worker whose lease was reclaimed gets `undefined`.
   * A patch that sets DEAD_LETTERED also writes the dead-letter record in the same step, so a
   * delivery is dead-lettered exactly once and never without a DLQ entry.
   */
  finishAttempt(
    claimed: Delivery,
    patch: Partial<Delivery>,
    now: number,
    deadLetterReason: DeadLetterReason = "NON_RETRYABLE"
  ): Delivery | undefined {
    const current = this.deliveries.get(claimed.id);
    if (
      !current ||
      current.status !== "IN_FLIGHT" ||
      current.leaseOwner !== claimed.leaseOwner ||
      current.version !== claimed.version
    ) {
      return undefined;
    }
    const patched = Object.assign(current, patch, {
      leaseOwner: null,
      leaseUntil: null,
      version: current.version + 1,
      updatedAt: now,
    }) as Delivery;
    if (patched.status === "DELIVERED" || patched.status === "DEAD_LETTERED") this.untrack(patched);
    if (patched.status === "DEAD_LETTERED") {
      this.deadLetters.set(current.id, {
        deliveryId: current.id,
        tenantId: current.tenantId,
        endpointId: current.endpointId,
        conversationId: current.conversationId,
        payload: current.payload,
        reason: deadLetterReason,
        lastError: current.lastError,
        attemptCount: current.attemptCount,
        correlationId: current.correlationId,
        deadLetteredAt: now,
      });
    }
    return { ...current };
  }

  listDeadLetters(tenantId?: string): DeadLetter[] {
    return Array.from(this.deadLetters.values())
      .filter((dl) => tenantId === undefined || dl.tenantId === tenantId)
      .sort((a, b) => a.deadLetteredAt - b.deadLetteredAt)
      .map((dl) => ({ ...dl }));
  }

  getDeadLetter(deliveryId: string): DeadLetter | undefined {
    const dl = this.deadLetters.get(deliveryId);
    return dl ? { ...dl } : undefined;
  }

  /**
   * Updates the per-endpoint circuit breaker (shared by all workers). `failure` = timeout, network
   * error, 5xx or 408; `neutral` (e.g. 429) leaves the breaker untouched; anything else means the
   * endpoint answered. Late results while OPEN are ignored - only the half-open probe may close it.
   */
  recordEndpointResult(
    endpointId: string,
    outcome: "success" | "failure" | "neutral",
    now: number,
    policy: BreakerPolicy
  ): { from: EndpointState; to: EndpointState } | undefined {
    const ep = this.endpoints.get(endpointId);
    if (!ep || outcome === "neutral" || ep.state === "CIRCUIT_OPEN") return undefined;
    const from = ep.state;

    if (outcome === "success") {
      ep.consecutiveFailures = 0;
      ep.state = "CLOSED";
      ep.circuitOpenUntil = null;
    } else {
      ep.consecutiveFailures += 1;
      if (ep.state === "HALF_OPEN" || ep.consecutiveFailures >= policy.failureThreshold) {
        ep.state = "CIRCUIT_OPEN";
        ep.circuitOpenUntil = now + policy.openMs;
      }
    }
    return from === ep.state ? undefined : { from, to: ep.state };
  }
}

export function createSeededStore(now = Date.now()): InMemoryStore {
  const endpoints: WebhookEndpoint[] = [
    {
      id: "ep-tenant-a-slow",
      tenantId: "tenant-a",
      url: "https://tenant-a.example.test/webhooks/slow",
      state: "CLOSED",
      consecutiveFailures: 0,
      circuitOpenUntil: null,
    },
    {
      id: "ep-tenant-a-fail",
      tenantId: "tenant-a",
      url: "https://tenant-a.example.test/webhooks/fail-500",
      state: "CLOSED",
      consecutiveFailures: 0,
      circuitOpenUntil: null,
    },
    {
      id: "ep-tenant-b-healthy",
      tenantId: "tenant-b",
      url: "https://tenant-b.example.test/webhooks/ok",
      state: "CLOSED",
      consecutiveFailures: 0,
      circuitOpenUntil: null,
    },
    {
      id: "ep-tenant-c-ratelimit",
      tenantId: "tenant-c",
      url: "https://tenant-c.example.test/webhooks/rate-limit",
      state: "CLOSED",
      consecutiveFailures: 0,
      circuitOpenUntil: null,
    },
  ];

  const deliveries: Delivery[] = [
    {
      id: "del-a-1",
      endpointId: "ep-tenant-a-slow",
      tenantId: "tenant-a",
      conversationId: "conv-a-1",
      payload: { event: "MESSAGE_SENT", messageId: "msg-a-1" },
      status: "PENDING",
      attemptCount: 0,
      nextAttemptAt: now,
      leaseOwner: null,
      leaseUntil: null,
      version: 0,
      idempotencyKey: "seed-del-a-1",
      correlationId: "seed-corr-a-1",
      lastError: null,
      createdAt: now - 5_000,
      updatedAt: now - 5_000,
    },
    {
      id: "del-b-1",
      endpointId: "ep-tenant-b-healthy",
      tenantId: "tenant-b",
      conversationId: "conv-b-1",
      payload: { event: "MESSAGE_DELIVERED", messageId: "msg-b-1" },
      status: "PENDING",
      attemptCount: 0,
      nextAttemptAt: now,
      leaseOwner: null,
      leaseUntil: null,
      version: 0,
      idempotencyKey: "seed-del-b-1",
      correlationId: "seed-corr-b-1",
      lastError: null,
      createdAt: now - 2_000,
      updatedAt: now - 2_000,
    },
  ];

  return new InMemoryStore(endpoints, deliveries);
}
