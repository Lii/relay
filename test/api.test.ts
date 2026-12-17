import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import { after, before, test } from "node:test";
import { Queue } from "../src/queue";
import { createApp } from "../src/server";

const queue = new Queue();
const server = createApp(queue);
let base = "";

before(async () => {
  await new Promise<void>((resolve) => server.listen(0, resolve));
  base = `http://localhost:${(server.address() as AddressInfo).port}`;
});
after(() => {
  server.close();
  queue.close();
});

async function call(method: string, path: string, body?: unknown) {
  const response = await fetch(base + path, { method, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: response.status, data: response.status === 204 ? null : ((await response.json()) as Record<string, any>) };
}

test("a worker in any language can drive the queue over HTTP", async () => {
  const created = await call("POST", "/queues/emails/jobs", { payload: { to: "ada@example.com" }, uniqueKey: "welcome-ada" });
  assert.equal(created.status, 201);
  assert.equal((await call("POST", "/queues/emails/jobs", { payload: {}, uniqueKey: "welcome-ada" })).status, 200, "deduplicated");

  const claimed = await call("POST", "/queues/emails/claim", { worker: "py-1", leaseMs: 5000 });
  assert.equal(claimed.data?.payload.to, "ada@example.com");
  assert.equal((await call("POST", "/queues/emails/claim", { worker: "py-2" })).status, 204, "nothing else to do");

  assert.equal((await call("POST", `/jobs/${claimed.data?.id}/heartbeat`, { worker: "py-1" })).status, 200);
  assert.equal((await call("POST", `/jobs/${claimed.data?.id}/complete`, { worker: "py-2" })).status, 409, "not py-2's job");
  const done = await call("POST", `/jobs/${claimed.data?.id}/complete`, { worker: "py-1", result: { messageId: "m1" } });
  assert.equal(done.data?.status, "done");
  assert.deepEqual((await call("GET", "/queues/emails/stats")).data, { queue: "emails", queued: 0, running: 0, done: 1, dead: 0, oldestReadyMs: 0 });
});

test("failed jobs land in dead letters and can be retried", async () => {
  const { data: job } = await call("POST", "/queues/exports/jobs", { payload: { id: 1 }, maxAttempts: 1 });
  await call("POST", "/queues/exports/claim", { worker: "w" });
  const failed = await call("POST", `/jobs/${job?.id}/fail`, { worker: "w", error: "disk full" });
  assert.equal(failed.data?.status, "dead");
  assert.equal((await call("GET", "/queues/exports/dead")).data?.jobs[0].lastError, "disk full");
  assert.equal((await call("POST", `/jobs/${job?.id}/retry`)).data?.status, "queued");
});

test("schedules and bad input", async () => {
  assert.equal((await call("PUT", "/schedules/nightly", { cron: "0 3 * * *", queue: "backups" })).status, 200);
  assert.equal((await call("PUT", "/schedules/bad", { cron: "every day", queue: "backups" })).status, 400);
  assert.equal((await call("POST", "/queues/bad name!/jobs", { payload: 1 })).status, 400);
  assert.equal((await call("POST", "/queues/x/jobs", { payload: 1, priority: 1.5 })).status, 400);
  assert.equal((await call("GET", "/jobs/999")).status, 404);
  assert.equal((await call("POST", "/queues/x/claim", {})).status, 400);
});
