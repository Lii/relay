import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { nextRun, parseCron } from "../src/cron";
import { LeaseLostError, Queue } from "../src/queue";
import { Worker } from "../src/worker";

// A queue on a clock the test controls.
function setup(random = () => 0.5) {
  let now = Date.UTC(2026, 0, 5, 12, 0, 0); // a Monday, noon UTC
  const queue = new Queue(":memory:", { now: () => now, random, backoffBaseMs: 1000, backoffCapMs: 60_000 });
  return { queue, advance: (ms: number) => (now += ms), now: () => now };
}

test("jobs run in priority order, oldest first among equals, and not before they are due", () => {
  const { queue, advance } = setup();
  queue.enqueue("mail", { n: 1 });
  queue.enqueue("mail", { n: 2 }, { priority: 5 });
  queue.enqueue("mail", { n: 3 });
  queue.enqueue("mail", { n: 4 }, { delayMs: 60_000, priority: 100 });
  const order = [1, 2, 3].map(() => (queue.claim("mail", "w")!.payload as { n: number }).n);
  assert.deepEqual(order, [2, 1, 3]);
  assert.equal(queue.claim("mail", "w"), null, "the delayed job is not ready yet");
  advance(60_000);
  assert.equal((queue.claim("mail", "w")!.payload as { n: number }).n, 4);
  assert.equal(queue.claim("other", "w"), null, "queues are separate");
});

test("a unique key enqueues once", () => {
  const { queue } = setup();
  const first = queue.enqueue("billing", { invoice: 7 }, { uniqueKey: "invoice-7" });
  const second = queue.enqueue("billing", { invoice: 7 }, { uniqueKey: "invoice-7" });
  assert.equal(first.created, true);
  assert.equal(second.created, false);
  assert.equal(second.job.id, first.job.id);
  assert.equal(queue.stats("billing").queued, 1);
});

test("failures retry with capped exponential backoff, then go to dead letters", () => {
  const { queue, advance, now } = setup(() => 0.999);
  const { job } = queue.enqueue("sync", {}, { maxAttempts: 4 });
  const waits: number[] = [];
  for (let attempt = 1; attempt <= 4; attempt++) {
    const claimed = queue.claim("sync", "w");
    assert.equal(claimed?.attempts, attempt);
    const failed = queue.fail(job.id, "w", `boom ${attempt}`);
    if (attempt < 4) {
      assert.equal(failed.status, "queued");
      waits.push(failed.runAt - now());
      assert.equal(queue.claim("sync", "w"), null, "not before the backoff is over");
      advance(failed.runAt - now());
    } else {
      assert.equal(failed.status, "dead");
      assert.equal(failed.lastError, "boom 4");
    }
  }
  // Full jitter at the top of the range: just under 1s, 2s, 4s.
  assert.deepEqual(waits, [999, 1998, 3996]);
  assert.equal(queue.backoff(20), 59_940, "capped at a minute");
  assert.deepEqual(queue.dead("sync").map((j) => j.id), [job.id]);
  const retried = queue.retry(job.id);
  assert.deepEqual([retried.status, retried.attempts], ["queued", 0]);
});

test("a dead worker's lease expires and someone else finishes the job", () => {
  const { queue, advance } = setup();
  const { job } = queue.enqueue("video", { file: "a.mov" });
  queue.claim("video", "crashed", 10_000);
  advance(5_000);
  assert.equal(queue.claim("video", "healthy", 10_000), null, "still leased");
  advance(6_000);
  const rescued = queue.claim("video", "healthy", 10_000);
  assert.equal(rescued?.id, job.id);
  assert.equal(rescued?.attempts, 2);
  // The stalled worker wakes up and tries to report: its lease is gone.
  assert.throws(() => queue.complete(job.id, "crashed", "late"), LeaseLostError);
  assert.deepEqual(queue.complete(job.id, "healthy", { frames: 900 }).result, { frames: 900 });
});

test("heartbeats keep a long job's lease alive", () => {
  const { queue, advance } = setup();
  const { job } = queue.enqueue("report", {});
  queue.claim("report", "w", 10_000);
  for (let i = 0; i < 5; i++) {
    advance(8_000);
    queue.heartbeat(job.id, "w", 10_000);
  }
  assert.equal(queue.reap(), 0);
  assert.equal(queue.get(job.id).status, "running");
});

test("two workers never claim the same job, even across connections", () => {
  const dir = mkdtempSync(join(tmpdir(), "relay-"));
  try {
    const path = join(dir, "jobs.db");
    const a = new Queue(path);
    const b = new Queue(path);
    for (let i = 0; i < 200; i++) a.enqueue("q", { i });
    const seen = new Set<number>();
    for (let i = 0; i < 100; i++) {
      for (const [queue, name] of [[a, "a"], [b, "b"]] as const) {
        const job = queue.claim("q", name);
        assert.ok(job && !seen.has(job.id), "each job is claimed exactly once");
        seen.add(job.id);
      }
    }
    assert.equal(seen.size, 200);
    a.close();
    b.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("cron expressions parse and find the next run", () => {
  const at = (iso: string) => new Date(iso);
  const next = (expr: string, from: string) => nextRun(parseCron(expr), at(from)).toISOString();
  assert.equal(next("*/15 * * * *", "2026-01-05T12:07:30Z"), "2026-01-05T12:15:00.000Z");
  assert.equal(next("0 9 * * MON-FRI", "2026-01-09T09:00:00Z"), "2026-01-12T09:00:00.000Z", "Friday 9:00 -> Monday");
  assert.equal(next("30 2 1 * *", "2026-01-15T00:00:00Z"), "2026-02-01T02:30:00.000Z");
  assert.equal(next("0 0 29 2 *", "2026-03-01T00:00:00Z"), "2028-02-29T00:00:00.000Z", "the next leap day");
  assert.equal(next("0 12 13 * 5", "2026-01-01T00:00:00Z"), "2026-01-02T12:00:00.000Z", "either day field may match");
  assert.equal(next("0 0 * * 7", "2026-01-05T00:00:00Z"), "2026-01-11T00:00:00.000Z", "7 is Sunday");
  assert.throws(() => parseCron("* * * *"), /five fields/);
  assert.throws(() => parseCron("61 * * * *"), /outside/);
  assert.throws(() => nextRun(parseCron("0 0 30 2 *"), at("2026-01-01T00:00:00Z")), /never runs/);
});

test("schedules enqueue each run exactly once, even with two schedulers", () => {
  const { queue, advance } = setup();
  queue.schedule("digest", "0 * * * *", "mail", { kind: "digest" });
  assert.equal(queue.tick(), 0, "not due yet");
  advance(60 * 60_000);
  assert.equal(queue.tick(), 1);
  assert.equal(queue.tick(), 0, "a second scheduler finds nothing left to do");
  // After three hours of downtime, only the latest missed run is enqueued.
  advance(3 * 60 * 60_000);
  assert.equal(queue.tick(), 1);
  assert.equal(queue.stats("mail").queued, 2);
});

test("a worker processes jobs concurrently, retries failures, and stops cleanly", async () => {
  const queue = new Queue(":memory:", { backoffBaseMs: 1, backoffCapMs: 5 });
  for (let i = 0; i < 20; i++) queue.enqueue("images", { i, flaky: i % 5 === 0 }, { maxAttempts: 3 });
  const attempts = new Map<number, number>();
  let active = 0;
  let peak = 0;
  const worker = new Worker(queue, "images", async ({ i, flaky }: { i: number; flaky: boolean }) => {
    active++;
    peak = Math.max(peak, active);
    attempts.set(i, (attempts.get(i) ?? 0) + 1);
    await new Promise((r) => setTimeout(r, 5));
    active--;
    if (flaky && attempts.get(i) === 1) throw new Error("transient");
    return { resized: i };
  }, { concurrency: 4, idleMs: 5 });
  worker.start();
  for (let i = 0; i < 200 && queue.stats("images").done < 20; i++) await new Promise((r) => setTimeout(r, 10));
  await worker.stop();
  assert.equal(queue.stats("images").done, 20);
  assert.equal(worker.failed, 4, "the four flaky jobs failed once each");
  assert.ok(peak > 1 && peak <= 4, `ran up to 4 at once, saw ${peak}`);
});
