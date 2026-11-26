import type { Delivery, WebhookEndpoint } from "../domain/types.js";

export interface WebhookHttpResponse {
  status: number;
  retryAfterSeconds?: number;
  body?: string;
}

export interface SendContext {
  /** Stable across retries of the same delivery; receivers send it as `Idempotency-Key` to dedupe. */
  idempotencyKey: string;
  /** Sent as `X-Correlation-Id`. */
  correlationId: string;
  attempt: number;
  /** Aborted when the per-attempt timeout elapses, so the request can be cancelled. */
  signal?: AbortSignal;
}

export interface WebhookHttpClient {
  send(endpoint: WebhookEndpoint, delivery: Delivery, ctx?: SendContext): Promise<WebhookHttpResponse>;
}

export class StubWebhookHttpClient implements WebhookHttpClient {
  async send(endpoint: WebhookEndpoint, _delivery: Delivery, ctx?: SendContext): Promise<WebhookHttpResponse> {
    const signal = ctx?.signal;
    if (endpoint.url.includes("slow") || endpoint.url.includes("timeout")) {
      await delay(2_000, signal);
      return { status: 504, body: "Gateway Timeout" };
    }

    if (endpoint.url.includes("fail-500")) {
      await delay(25, signal);
      return { status: 500, body: "Internal Server Error" };
    }

    if (endpoint.url.includes("rate-limit")) {
      await delay(20, signal);
      return { status: 429, retryAfterSeconds: 5, body: "Too Many Requests" };
    }

    await delay(15, signal);
    return { status: 200, body: "OK" };
  }
}

function delay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal!.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
