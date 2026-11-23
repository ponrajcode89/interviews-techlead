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
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}
