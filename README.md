# relay

[![CI](https://github.com/Lii/relay/actions/workflows/ci.yml/badge.svg)](https://github.com/Lii/relay/actions/workflows/ci.yml)

A durable background job queue on SQLite: send the welcome email, resize the upload, sync the invoices, without making the user wait and without losing work when a process dies. Leases, retries with exponential backoff and jitter, dead letters, cron schedules, an in-process worker and an HTTP API for workers in any language. TypeScript on Node's built-in SQLite, with no runtime dependencies.

```ts
import { Queue } from "./src/queue";
import { Worker } from "./src/worker";

const queue = new Queue("relay.db");
queue.enqueue("emails", { to: "ada@example.com", template: "welcome" }, { uniqueKey: "welcome-ada" });
queue.schedule("nightly-digest", "0 7 * * MON-FRI", "emails", { template: "digest" });

new Worker(queue, "emails", async (payload) => {
  await sendEmail(payload.to, payload.template);
}, { concurrency: 8 }).start();
```

## Guarantees

- **At-least-once delivery.** A job stays on disk until a worker reports it done. If the worker crashes, its lease runs out and the job goes back on the queue.
- **No double claims.** Claiming is a single `UPDATE ... RETURNING` that picks and leases the next job in one statement. A test runs two connections to the same database against 200 jobs and checks that every job is claimed exactly once.
- **Fencing.** Only the worker holding a job's current lease can complete or fail it. A worker that stalled, lost its lease and wakes up later gets a `LeaseLostError` instead of overwriting the result of the worker that took over.
- **Retries that back off.** A failed job waits a random time between zero and `base × 2^(attempt−1)`, capped (exponential backoff with full jitter), so a struggling dependency is not hit by every retry at once. After `maxAttempts` it moves to dead letters with its last error, and can be retried by hand.
- **Exactly-once scheduling.** Each scheduled run is enqueued with a unique key made of the schedule's name and the run time, so two schedulers ticking at once, or a tick repeated after a crash, still produce one job. After downtime only the latest missed run is enqueued, not a backlog.
- **Idempotent enqueue.** Give a job a `uniqueKey` and enqueuing it again returns the existing job.

## How it works

Jobs live in one table with a status of `queued`, `running`, `done` or `dead`. A covering index on `(queue, status, priority DESC, run_at, id)` makes "the next ready job" an index lookup. A claim sets the job running, stamps the worker's name and a lease expiry, and counts the attempt. Workers renew the lease with heartbeats while they work; anything whose lease has passed is reaped back to `queued`, or to `dead` if that was its last attempt.

The database runs in WAL mode, so readers never block the writer, and with a busy timeout, so competing writers wait for the lock instead of failing. Time and randomness are injected, which is what lets the tests check backoff ranges, lease expiry and cron schedules to the millisecond without sleeping.

Cron expressions are parsed by hand: five fields with lists, ranges, steps and names, Sunday as 0 or 7, and classic cron's rule that when both day fields are set a day matches either. Finding the next run skips whole months, days and hours that cannot match, so even "29 February" is found quickly, and impossible schedules like "30 February" are reported instead of looping forever.

## HTTP API

| Method | Path | Body | Result |
| --- | --- | --- | --- |
| `POST` | `/queues/:queue/jobs` | `{ payload, delayMs?, priority?, maxAttempts?, uniqueKey? }` | The job (201 new, 200 existing) |
| `POST` | `/queues/:queue/claim` | `{ worker, leaseMs? }` | The next job, or 204 |
| `POST` | `/jobs/:id/heartbeat` | `{ worker, leaseMs? }` | Extends the lease |
| `POST` | `/jobs/:id/complete` | `{ worker, result? }` | 409 if the lease was lost |
| `POST` | `/jobs/:id/fail` | `{ worker, error }` | Schedules a retry, or dead-letters |
| `POST` | `/jobs/:id/retry` | | Sends a dead job round again |
| `GET` | `/jobs/:id` | | One job |
| `GET` | `/queues/:queue/stats` | | Counts by status and the age of the oldest ready job |
| `GET` | `/queues/:queue/dead` | | Dead letters, newest first |
| `PUT` | `/schedules/:name` | `{ cron, queue, payload? }` | Creates or updates a schedule |

`oldestReadyMs` in the stats is the number to alert on: it grows when workers fall behind.

## Run it

```sh
npm install
npm start     # http://localhost:4600, with the scheduler and reaper ticking every second
npm test
```

`DATABASE_PATH` sets the SQLite file (default `relay.db`).

## Layout

```
src/queue.ts    the queue: enqueue, claim, leases, retries, dead letters, schedules
src/cron.ts     cron parsing and next-run calculation
src/worker.ts   an in-process worker with concurrency, heartbeats and graceful stop
src/server.ts   the HTTP API
```

## Limits

One SQLite file means one machine. That covers a great deal of real traffic, but a fleet of machines needs a networked database underneath; the leasing and fencing design carries over unchanged.
