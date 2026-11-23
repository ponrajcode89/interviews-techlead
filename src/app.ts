import express, { type NextFunction, type Request, type Response } from "express";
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
}

export function createApp(deps: AppDependencies = {}) {
  const store = deps.store ?? createSeededStore();
  const app = express();

  app.use(express.json());

  app.get("/health", (_req, res) => {
    res.json({ status: "ok" });
  });

  app.get("/v1/endpoints", (_req, res) => {
    res.json(store.listEndpoints());
  });

  app.get("/v1/deliveries", (_req, res) => {
    res.json(store.listDeliveries());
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
      });
      return;
    }

    res.status(500).json({
      title: "Internal Server Error",
      status: 500,
      detail: "Unexpected error",
    });
  });

  return { app, store };
}
