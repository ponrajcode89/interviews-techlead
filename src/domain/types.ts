export type EndpointState = "CLOSED" | "CIRCUIT_OPEN" | "HALF_OPEN";

export type DeliveryStatus =
  | "PENDING"
  | "IN_FLIGHT"
  | "DELIVERED"
  | "FAILED"
  | "DEAD_LETTERED";

export interface WebhookEndpoint {
  id: string;
  tenantId: string;
  url: string;
  state: EndpointState;
  consecutiveFailures: number;
  circuitOpenUntil: number | null;
}

export interface Delivery {
  id: string;
  endpointId: string;
  tenantId: string;
  conversationId: string;
  payload: Record<string, unknown>;
  status: DeliveryStatus;
  attemptCount: number;
  nextAttemptAt: number;
  leaseOwner: string | null;
  leaseUntil: number | null;
  version: number;
  /** Client-supplied key (scoped per tenant) that deduplicates delivery creation. */
  idempotencyKey: string | null;
  /** Correlation id of the request that created the delivery; propagated through every attempt. */
  correlationId: string | null;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

export type DeadLetterReason = "MAX_ATTEMPTS_EXCEEDED" | "NON_RETRYABLE" | "ENDPOINT_NOT_FOUND";

/** Terminal record of a delivery that will not be retried automatically. */
export interface DeadLetter {
  deliveryId: string;
  tenantId: string;
  endpointId: string;
  conversationId: string;
  payload: Record<string, unknown>;
  reason: DeadLetterReason;
  lastError: string | null;
  attemptCount: number;
  correlationId: string | null;
  deadLetteredAt: number;
}
