import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { createApp } from "../src/app.js";
import { createLogger, redact } from "../src/observability/logger.js";
import { parseApiKeys } from "../src/security/apiKey.js";

process.env.LOG_LEVEL = "silent";

const API_KEY = "test-key-1";

async function startTestServer(apiKeys = [API_KEY], logger?: ReturnType<typeof createLogger>) {
  const { app, store } = createApp({ apiKeys, logger });
  const server = await new Promise<ReturnType<typeof app.listen>>((resolve) => {
    const s = app.listen(0, "127.0.0.1", () => resolve(s));
  });
  const { port } = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${port}`;
  return {
    baseUrl,
    store,
    get: (path: string, headers: Record<string, string> = { "x-api-key": API_KEY }) => fetch(`${baseUrl}${path}`, { headers }),
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      }),
  };
}

test("GET /health returns ok", async () => {
  const srv = await startTestServer();
  try {
    const res = await fetch(`${srv.baseUrl}/health`);
    assert.equal(res.status, 200);
    assert.deepEqual(await res.json(), { status: "ok" });
  } finally {
    await srv.close();
  }
});

test("GET /v1/endpoints returns seeded endpoints", async () => {
  const srv = await startTestServer();
  try {
    const res = await srv.get("/v1/endpoints");
    assert.equal(res.status, 200);
    const body = (await res.json()) as Array<{ id: string }>;
    assert.equal(body.length, 4);
  } finally {
    await srv.close();
  }
});

test("GET /v1/deliveries/:id returns seeded delivery and 404 when missing", async () => {
  const srv = await startTestServer();
  try {
    const okRes = await srv.get("/v1/deliveries/del-b-1");
    assert.equal(okRes.status, 200);
    const delivery = (await okRes.json()) as { id: string; tenantId: string; status: string };
    assert.equal(delivery.id, "del-b-1");
    assert.equal(delivery.tenantId, "tenant-b");
    assert.equal(delivery.status, "PENDING");

    const missingRes = await srv.get("/v1/deliveries/does-not-exist");
    assert.equal(missingRes.status, 404);
    const problem = (await missingRes.json()) as { title: string; status: number };
    assert.equal(problem.title, "Delivery Not Found");
    assert.equal(problem.status, 404);
  } finally {
    await srv.close();
  }
});

test("/v1 requires a valid API key; /health stays open", async () => {
  const srv = await startTestServer([API_KEY, "rotated-key"]);
  try {
    assert.equal((await srv.get("/health", {})).status, 200);

    const missing = await srv.get("/v1/endpoints", {});
    assert.equal(missing.status, 401);
    assert.match(missing.headers.get("www-authenticate") ?? "", /ApiKey/);
    assert.equal(((await missing.json()) as { title: string }).title, "Unauthorized");

    assert.equal((await srv.get("/v1/endpoints", { "x-api-key": "wrong" })).status, 401);
    assert.equal((await srv.get("/v1/endpoints", { "x-api-key": API_KEY + "x" })).status, 401);
    assert.equal((await srv.get("/v1/endpoints", { "x-api-key": "rotated-key" })).status, 200);

    const unauthPost = await fetch(`${srv.baseUrl}/v1/deliveries`, { method: "POST", body: "{}" });
    assert.equal(unauthPost.status, 401);
  } finally {
    await srv.close();
  }
});

test("auth failures are logged without leaking the presented key; malformed JSON is a 400", async () => {
  const lines: string[] = [];
  const srv = await startTestServer([API_KEY], createLogger({ sink: (l) => lines.push(l), level: "debug" }));
  try {
    await srv.get("/v1/endpoints", { "x-api-key": "super-secret-guess" });
    const bad = await fetch(`${srv.baseUrl}/v1/deliveries`, {
      method: "POST",
      headers: { "x-api-key": API_KEY, "content-type": "application/json", "idempotency-key": "k" },
      body: "{not json",
    });
    assert.equal(bad.status, 400);
    assert.ok(bad.headers.get("x-correlation-id"));

    const parsed = lines.map((l) => JSON.parse(l) as Record<string, unknown>);
    const rejected = parsed.find((l) => l.event === "auth.rejected");
    assert.equal(rejected?.reason, "invalid_key");
    assert.ok(rejected?.correlationId);
    assert.ok(!lines.join("\n").includes("super-secret-guess"));
  } finally {
    await srv.close();
  }
});

test("logger filters by level and redacts sensitive fields; parseApiKeys trims and drops blanks", () => {
  const lines: Array<Record<string, unknown>> = [];
  const logger = createLogger({ sink: (l) => lines.push(JSON.parse(l)), level: "warn" });
  logger.info("dropped");
  logger.warn("kept", { apiKey: "abc", nested: { Authorization: "Bearer x", ok: 1 } });
  assert.equal(lines.length, 1);
  assert.equal(lines[0].event, "kept");
  assert.equal(lines[0].service, "webhook-dispatcher");
  assert.equal(lines[0].apiKey, "[REDACTED]");
  assert.deepEqual(lines[0].nested, { Authorization: "[REDACTED]", ok: 1 });
  assert.deepEqual(redact({ password: "p", list: [{ token: "t" }] }), { password: "[REDACTED]", list: [{ token: "[REDACTED]" }] });

  assert.deepEqual(parseApiKeys(" a, ,b ,"), ["a", "b"]);
  assert.deepEqual(parseApiKeys(undefined), []);
});
