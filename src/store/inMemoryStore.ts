import type { Delivery, WebhookEndpoint } from "../domain/types.js";

export class InMemoryStore {
  private readonly endpoints = new Map<string, WebhookEndpoint>();
  private readonly deliveries = new Map<string, Delivery>();

  constructor(
    initialEndpoints: WebhookEndpoint[] = [],
    initialDeliveries: Delivery[] = []
  ) {
    for (const endpoint of initialEndpoints) {
      this.endpoints.set(endpoint.id, { ...endpoint });
    }
    for (const delivery of initialDeliveries) {
      this.deliveries.set(delivery.id, { ...delivery });
    }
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
    this.deliveries.set(delivery.id, { ...delivery });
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
      lastError: null,
      createdAt: now - 2_000,
      updatedAt: now - 2_000,
    },
  ];

  return new InMemoryStore(endpoints, deliveries);
}
