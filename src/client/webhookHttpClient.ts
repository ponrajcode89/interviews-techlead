import type { Delivery, WebhookEndpoint } from "../domain/types.js";

export interface WebhookHttpResponse {
  status: number;
  retryAfterSeconds?: number;
  body?: string;
}

export interface WebhookHttpClient {
  send(endpoint: WebhookEndpoint, delivery: Delivery): Promise<WebhookHttpResponse>;
}

export class StubWebhookHttpClient implements WebhookHttpClient {
  async send(endpoint: WebhookEndpoint, _delivery: Delivery): Promise<WebhookHttpResponse> {
    if (endpoint.url.includes("slow") || endpoint.url.includes("timeout")) {
      await delay(2_000);
      return { status: 504, body: "Gateway Timeout" };
    }

    if (endpoint.url.includes("fail-500")) {
      await delay(25);
      return { status: 500, body: "Internal Server Error" };
    }

    if (endpoint.url.includes("rate-limit")) {
      await delay(20);
      return { status: 429, retryAfterSeconds: 5, body: "Too Many Requests" };
    }

    await delay(15);
    return { status: 200, body: "OK" };
  }
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
