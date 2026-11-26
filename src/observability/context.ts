import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import type { NextFunction, Request, Response } from "express";

export const CORRELATION_HEADER = "x-correlation-id";

export interface LogContext {
  correlationId: string;
  deliveryId?: string;
  workerId?: string;
  attempt?: number;
}

const storage = new AsyncLocalStorage<LogContext>();

export function getContext(): LogContext | undefined {
  return storage.getStore();
}

export function runWithContext<T>(ctx: LogContext, fn: () => T): T {
  return storage.run({ ...storage.getStore(), ...ctx }, fn);
}

const VALID_CORRELATION_ID = /^[A-Za-z0-9._-]{1,128}$/;

export function newCorrelationId(): string {
  return randomUUID();
}

/** Reuses a well-formed inbound X-Correlation-Id, otherwise generates one (never trust arbitrary header content in logs). */
export function correlationMiddleware(req: Request, res: Response, next: NextFunction): void {
  const inbound = req.header(CORRELATION_HEADER);
  const correlationId = inbound && VALID_CORRELATION_ID.test(inbound) ? inbound : newCorrelationId();
  res.setHeader(CORRELATION_HEADER, correlationId);
  runWithContext({ correlationId }, next);
}
