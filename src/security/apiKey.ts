import { createHash, timingSafeEqual } from "node:crypto";
import type { NextFunction, Request, Response } from "express";
import type { Logger } from "../observability/logger.js";

export const API_KEY_HEADER = "x-api-key";

/** Parses a comma-separated key list (e.g. the API_KEYS env var), ignoring blanks. */
export function parseApiKeys(raw: string | undefined): string[] {
  return (raw ?? "")
    .split(",")
    .map((k) => k.trim())
    .filter(Boolean);
}

const digest = (value: string) => createHash("sha256").update(value).digest();

/**
 * Requires a valid `X-API-Key` header. Keys are compared as fixed-length SHA-256 digests with
 * timingSafeEqual, so response time leaks neither the key length nor how much of it matched.
 * The presented key is never logged.
 */
export function apiKeyAuth(apiKeys: string[], logger: Logger) {
  if (apiKeys.length === 0) throw new Error("apiKeyAuth requires at least one API key");
  const accepted = apiKeys.map(digest);

  return (req: Request, res: Response, next: NextFunction): void => {
    const presented = req.header(API_KEY_HEADER);
    const valid = presented !== undefined && accepted.map((k) => timingSafeEqual(k, digest(presented))).some(Boolean);
    if (valid) {
      next();
      return;
    }
    logger.warn("auth.rejected", { method: req.method, path: req.path, reason: presented ? "invalid_key" : "missing_key" });
    res.setHeader("WWW-Authenticate", `ApiKey realm="webhook-dispatcher", header="${API_KEY_HEADER}"`);
    res.status(401).json({
      title: "Unauthorized",
      status: 401,
      detail: `A valid ${API_KEY_HEADER} header is required`,
    });
  };
}
