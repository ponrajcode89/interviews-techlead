import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { createApp } from "../src/app.js";

async function startTestServer() {
  const { app, store } = createApp();
  const server = await new Promise<ReturnType<typeof app.listen>>((resolve) => {
    const s = app.listen(0, "127.0.0.1", () => resolve(s));
  });
  const { port } = server.address() as AddressInfo;
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    store,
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
    const res = await fetch(`${srv.baseUrl}/v1/endpoints`);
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
    const okRes = await fetch(`${srv.baseUrl}/v1/deliveries/del-b-1`);
    assert.equal(okRes.status, 200);
    const delivery = (await okRes.json()) as { id: string; tenantId: string; status: string };
    assert.equal(delivery.id, "del-b-1");
    assert.equal(delivery.tenantId, "tenant-b");
    assert.equal(delivery.status, "PENDING");

    const missingRes = await fetch(`${srv.baseUrl}/v1/deliveries/does-not-exist`);
    assert.equal(missingRes.status, 404);
    const problem = (await missingRes.json()) as { title: string; status: number };
    assert.equal(problem.title, "Delivery Not Found");
    assert.equal(problem.status, 404);
  } finally {
    await srv.close();
  }
});
