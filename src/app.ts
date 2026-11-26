import { createHash, randomUUID } from "node:crypto";
import express, { type NextFunction, type Request, type Response } from "express";
import { correlationMiddleware, getContext } from "./observability/context.js";
import { createLogger, errorFields, type Logger } from "./observability/logger.js";
import { apiKeyAuth } from "./security/apiKey.js";
import { createSeededStore, type InMemoryStore } from "./store/inMemoryStore.js";

export class HttpError extends Error {
  constructor(
    public readonly status: number,
    public readonly title: string,
    message: string
  ) {
    super(message);
  }
}

export interface AppDependencies {
  store?: InMemoryStore;
  logger?: Logger;
  /** Accepted API keys for /v1/*. Required: the API is never exposed unauthenticated. */
  apiKeys: string[];
}

const IDEMPOTENCY_KEY = /^[A-Za-z0-9._:-]{1,255}$/;

export function createApp(deps: AppDependencies) {
  const store = deps.store ?? createSeededStore();
  const logger = deps.logger ?? createLogger();
  const app = express();
  app.disable("x-powered-by");

  app.use(correlationMiddleware);
  app.use((req, res, next) => {
    const startedAt = Date.now();
    res.on("finish", () => {
      const level = req.path === "/health" ? "debug" : res.statusCode >= 500 ? "error" : res.statusCode >= 400 ? "warn" : "info";
      logger[level]("http.request", {
        method: req.method,
        path: req.path,
        status: res.statusCode,
        durationMs: Date.now() - startedAt,
      });
    });
    next();
  });

  app.get("/health", (_req, res) => {
    res.json({ status: "ok" });
  });

  // Auth runs before body parsing so unauthenticated callers can't make the server parse payloads.
  app.use("/v1", apiKeyAuth(deps.apiKeys, logger));
  app.use(express.json({ limit: "256kb" }));

  app.get("/v1/endpoints", (_req, res) => {
    res.json(store.listEndpoints());
  });

  app.get("/v1/deliveries", (_req, res) => {
    res.json(store.listDeliveries());
  });

  app.post("/v1/deliveries", (req, res, next) => {
    const key = req.header("idempotency-key");
    if (!key || !IDEMPOTENCY_KEY.test(key)) {
      next(new HttpError(400, "Invalid Idempotency Key", "Idempotency-Key header is required (1-255 chars of A-Z a-z 0-9 . _ : -)"));
      return;
    }

    const { endpointId, conversationId, payload } = (req.body ?? {}) as Record<string, unknown>;
    if (
      typeof endpointId !== "string" ||
      typeof conversationId !== "string" ||
      !conversationId ||
      typeof payload !== "object" ||
      payload === null ||
      Array.isArray(payload)
    ) {
      next(new HttpError(400, "Invalid Request", "endpointId, conversationId (strings) and payload (object) are required"));
      return;
    }

    const endpoint = store.getEndpoint(endpointId);
    if (!endpoint) {
      next(new HttpError(404, "Endpoint Not Found", `Endpoint not found: ${endpointId}`));
      return;
    }

    const fingerprint = createHash("sha256")
      .update(JSON.stringify([endpointId, conversationId, payload]))
      .digest("hex");
    const now = Date.now();
    const result = store.createIdempotent(endpoint.tenantId, key, fingerprint, () => ({
      id: randomUUID(),
      endpointId,
      tenantId: endpoint.tenantId,
      conversationId,
      payload: payload as Record<string, unknown>,
      status: "PENDING",
      attemptCount: 0,
      nextAttemptAt: now,
      leaseOwner: null,
      leaseUntil: null,
      version: 0,
      idempotencyKey: key,
      correlationId: getContext()?.correlationId ?? null,
      lastError: null,
      createdAt: now,
      updatedAt: now,
    }));

    if (result.kind === "conflict") {
      next(new HttpError(422, "Idempotency Key Reused", "Idempotency-Key was already used with a different request"));
      return;
    }

    logger.info(result.kind === "created" ? "delivery.accepted" : "delivery.idempotent_replay", {
      deliveryId: result.delivery.id,
      idempotencyKey: key,
    });
    res.setHeader("Idempotent-Replayed", String(result.kind === "replayed"));
    res.status(result.kind === "created" ? 202 : 200).json(result.delivery);
  });

  app.get("/v1/deliveries/:deliveryId", (req, res, next) => {
    const delivery = store.getDelivery(req.params.deliveryId);
    if (!delivery) {
      next(new HttpError(404, "Delivery Not Found", `Delivery not found: ${req.params.deliveryId}`));
      return;
    }
    res.json(delivery);
  });

  app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    if (err instanceof HttpError) {
      res.status(err.status).json({
        title: err.title,
        status: err.status,
        detail: err.message,
        correlationId: getContext()?.correlationId,
      });
      return;
    }

    const status = typeof (err as { status?: unknown })?.status === "number" ? (err as { status: number }).status : 500;
    if (status >= 400 && status < 500) {
      // body-parser errors (malformed JSON, payload too large)
      res.status(status).json({
        title: status === 413 ? "Payload Too Large" : "Bad Request",
        status,
        detail: "Request body could not be processed",
        correlationId: getContext()?.correlationId,
      });
      return;
    }

    logger.error("http.unhandled_error", errorFields(err));
    res.status(500).json({
      title: "Internal Server Error",
      status: 500,
      detail: "Unexpected error",
      correlationId: getContext()?.correlationId,
    });
  });

  return { app, store, logger };
}
