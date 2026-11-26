import type { WebhookHttpClient, WebhookHttpResponse } from "../client/webhookHttpClient.js";
import type { DeadLetterReason, Delivery } from "../domain/types.js";
import { newCorrelationId, runWithContext } from "../observability/context.js";
import { errorFields, type Logger } from "../observability/logger.js";
import type { InMemoryStore } from "../store/inMemoryStore.js";

export interface DispatcherOptions {
  store: InMemoryStore;
  client: WebhookHttpClient;
  logger: Logger;
  workers?: number;
  concurrencyPerWorker?: number;
  pollIntervalMs?: number;
  /** Must exceed attemptTimeoutMs, otherwise a live attempt could be reclaimed. */
  leaseMs?: number;
  /** Per-attempt timeout; the in-flight request is aborted when it elapses. */
  attemptTimeoutMs?: number;
  /** Total attempts (first try + retries) before the delivery is moved to the dead-letter queue. */
  maxAttempts?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  /** Consecutive endpoint failures that open that endpoint's circuit. */
  circuitFailureThreshold?: number;
  /** How long an opened circuit stays open before a single half-open probe is allowed. */
  circuitOpenMs?: number;
  /** Tenant isolation cap on concurrent jobs across all workers. */
  maxInFlightPerTenant?: number;
  now?: () => number;
  random?: () => number;
}

export interface WorkerStats {
  workerId: string;
  inFlight: number;
}

class AttemptTimeoutError extends Error {}

export class Dispatcher {
  private readonly o: Required<DispatcherOptions>;
  private readonly workers: Array<{ id: string; inFlight: number }>;
  private readonly active = new Set<Promise<void>>();
  private timer: NodeJS.Timeout | null = null;
  private running = false;

  constructor(options: DispatcherOptions) {
    this.o = {
      workers: 3,
      concurrencyPerWorker: 2,
      pollIntervalMs: 100,
      leaseMs: 30_000,
      attemptTimeoutMs: 10_000,
      maxAttempts: 5,
      baseBackoffMs: 1_000,
      maxBackoffMs: 60_000,
      circuitFailureThreshold: 5,
      circuitOpenMs: 30_000,
      maxInFlightPerTenant: 4,
      now: Date.now,
      random: Math.random,
      ...options,
    };
    if (this.o.leaseMs <= this.o.attemptTimeoutMs) {
      throw new Error("leaseMs must be greater than attemptTimeoutMs");
    }
    this.workers = Array.from({ length: this.o.workers }, (_, i) => ({ id: `worker-${i + 1}`, inFlight: 0 }));
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.timer = setInterval(() => this.tick(), this.o.pollIntervalMs);
    this.o.logger.info("dispatcher.started", {
      workers: this.o.workers,
      concurrencyPerWorker: this.o.concurrencyPerWorker,
    });
    this.tick();
  }

  /** Stops claiming new work and waits for in-flight attempts to finish. */
  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    await Promise.allSettled(Array.from(this.active));
    this.o.logger.info("dispatcher.stopped");
  }

  stats(): WorkerStats[] {
    return this.workers.map((w) => ({ workerId: w.id, inFlight: w.inFlight }));
  }

  private tick(): void {
    if (!this.running) return;
    for (const worker of this.workers) {
      const free = this.o.concurrencyPerWorker - worker.inFlight;
      if (free <= 0) continue;
      const claimed = this.o.store.claimDue(worker.id, free, this.o.now(), {
        leaseMs: this.o.leaseMs,
        maxInFlightPerTenant: this.o.maxInFlightPerTenant,
      });
      if (claimed.length > 0) {
        this.o.logger.debug("dispatcher.claimed", {
          workerId: worker.id,
          count: claimed.length,
          deliveryIds: claimed.map((d) => d.id),
        });
      }
      for (const delivery of claimed) {
        worker.inFlight += 1;
        const job: Promise<void> = this.process(worker.id, delivery)
          .catch((err) => this.o.logger.error("dispatcher.job_crashed", errorFields(err)))
          .finally(() => {
            worker.inFlight -= 1;
            this.active.delete(job);
            setImmediate(() => this.tick());
          });
        this.active.add(job);
      }
    }
  }

  private process(workerId: string, delivery: Delivery): Promise<void> {
    const correlationId = delivery.correlationId ?? newCorrelationId();
    return runWithContext(
      { correlationId, deliveryId: delivery.id, workerId, attempt: delivery.attemptCount },
      async () => {
        const { logger } = this.o;
        const endpoint = this.o.store.getEndpoint(delivery.endpointId);
        if (!endpoint) {
          this.deadLetter(delivery, "endpoint not found", "ENDPOINT_NOT_FOUND");
          return;
        }

        logger.info("delivery.attempt_started", { endpointId: endpoint.id, tenantId: delivery.tenantId });
        const startedAt = this.o.now();
        let response: WebhookHttpResponse | undefined;
        let failure: string | undefined;
        try {
          response = await this.sendWithTimeout(endpoint, delivery, correlationId);
        } catch (err) {
          failure = err instanceof AttemptTimeoutError ? "attempt timed out" : `request error: ${String(err)}`;
        }
        const durationMs = this.o.now() - startedAt;
        this.recordCircuit(endpoint.id, response, failure !== undefined);

        if (response && response.status >= 200 && response.status < 300) {
          const done = this.finish(delivery, { status: "DELIVERED", lastError: null });
          logger.info("delivery.delivered", { status: response.status, durationMs, applied: !!done });
          return;
        }

        const error = failure ?? `HTTP ${response!.status}`;
        const retryable = failure !== undefined || isRetryable(response!.status);
        if (!retryable) {
          this.deadLetter(delivery, error, "NON_RETRYABLE", durationMs);
          return;
        }
        if (delivery.attemptCount >= this.o.maxAttempts) {
          this.deadLetter(delivery, error, "MAX_ATTEMPTS_EXCEEDED", durationMs);
          return;
        }

        const delayMs =
          response?.status === 429 && response.retryAfterSeconds !== undefined
            ? response.retryAfterSeconds * 1_000
            : this.backoffMs(delivery.attemptCount);
        const done = this.finish(delivery, {
          status: "PENDING",
          lastError: error,
          nextAttemptAt: this.o.now() + delayMs,
        });
        logger.warn("delivery.retry_scheduled", { error, durationMs, retryInMs: delayMs, applied: !!done });
      }
    );
  }

  private deadLetter(delivery: Delivery, error: string, reason: DeadLetterReason, durationMs?: number): void {
    const done = this.o.store.finishAttempt(
      delivery,
      { status: "DEAD_LETTERED", lastError: error },
      this.o.now(),
      reason
    );
    if (!done) {
      this.o.logger.warn("delivery.stale_lease_ignored", { version: delivery.version });
      return;
    }
    this.o.logger.error("delivery.dead_lettered", {
      reason,
      error,
      durationMs,
      attempts: delivery.attemptCount,
      tenantId: delivery.tenantId,
      endpointId: delivery.endpointId,
    });
  }

  /** Feeds the endpoint-level breaker: timeouts/network/5xx/408 fail it, 429 is neutral, other answers are healthy. */
  private recordCircuit(endpointId: string, response: WebhookHttpResponse | undefined, threw: boolean): void {
    const status = response?.status;
    const outcome =
      threw || status === 408 || (status !== undefined && status >= 500)
        ? "failure"
        : status === 429
          ? "neutral"
          : "success";
    const change = this.o.store.recordEndpointResult(endpointId, outcome, this.o.now(), {
      failureThreshold: this.o.circuitFailureThreshold,
      openMs: this.o.circuitOpenMs,
    });
    if (change) {
      this.o.logger.warn("circuit.state_changed", { endpointId, from: change.from, to: change.to });
    }
  }

  private finish(claimed: Delivery, patch: Partial<Delivery>): Delivery | undefined {
    const result = this.o.store.finishAttempt(claimed, patch, this.o.now());
    if (!result) this.o.logger.warn("delivery.stale_lease_ignored", { version: claimed.version });
    return result;
  }

  private async sendWithTimeout(
    endpoint: NonNullable<ReturnType<InMemoryStore["getEndpoint"]>>,
    delivery: Delivery,
    correlationId: string
  ): Promise<WebhookHttpResponse> {
    const controller = new AbortController();
    let timeout: NodeJS.Timeout | undefined;
    const timedOut = new Promise<never>((_, reject) => {
      timeout = setTimeout(() => {
        const err = new AttemptTimeoutError();
        controller.abort(err);
        reject(err);
      }, this.o.attemptTimeoutMs);
    });
    try {
      return await Promise.race([
        this.o.client.send(endpoint, delivery, {
          idempotencyKey: delivery.id,
          correlationId,
          attempt: delivery.attemptCount,
          signal: controller.signal,
        }),
        timedOut,
      ]);
    } finally {
      clearTimeout(timeout);
    }
  }

  /** Exponential backoff with +/-20% jitter to avoid synchronized retry storms. */
  private backoffMs(attempt: number): number {
    const exp = Math.min(this.o.baseBackoffMs * 2 ** (attempt - 1), this.o.maxBackoffMs);
    return Math.round(exp * (0.8 + this.o.random() * 0.4));
  }
}

function isRetryable(status: number): boolean {
  return status === 408 || status === 429 || status >= 500;
}
