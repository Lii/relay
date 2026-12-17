// A durable job queue on SQLite. Jobs survive restarts, run at least once, and
// are retried with exponential backoff until they succeed or are moved to a
// dead-letter state for a person to look at.
//
// A worker claims a job with a lease. If the worker dies, the lease runs out and
// the job goes back on the queue for someone else. Only the worker holding the
// current lease can complete or fail a job, so a slow worker that lost its lease
// cannot overwrite the result of the one that took over.

import { DatabaseSync } from "node:sqlite";
import { nextRun, parseCron } from "./cron";

export type Status = "queued" | "running" | "done" | "dead";

export interface Job {
  id: number;
  queue: string;
  payload: unknown;
  status: Status;
  priority: number;
  runAt: number;
  attempts: number;
  maxAttempts: number;
  leaseUntil: number | null;
  worker: string | null;
  lastError: string | null;
  result: unknown;
  createdAt: number;
  finishedAt: number | null;
}

export interface EnqueueOptions {
  delayMs?: number;
  runAt?: number;
  // Higher runs first. Equal priorities run oldest first.
  priority?: number;
  maxAttempts?: number;
  // A second enqueue with the same key returns the first job instead of adding another.
  uniqueKey?: string;
}

export interface QueueOptions {
  // Injected so tests can move time forward instead of waiting.
  now?: () => number;
  random?: () => number;
  backoffBaseMs?: number;
  backoffCapMs?: number;
}

export class LeaseLostError extends Error {}
export class NotFoundError extends Error {}

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY,
    queue TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'done', 'dead')),
    priority INTEGER NOT NULL DEFAULT 0,
    run_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 1),
    lease_until INTEGER,
    worker TEXT,
    last_error TEXT,
    result TEXT,
    created_at INTEGER NOT NULL,
    finished_at INTEGER,
    unique_key TEXT UNIQUE
  );
  CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (queue, status, priority DESC, run_at, id);
  CREATE INDEX IF NOT EXISTS jobs_leases ON jobs (status, lease_until);
  CREATE TABLE IF NOT EXISTS schedules (
    name TEXT PRIMARY KEY,
    cron TEXT NOT NULL,
    queue TEXT NOT NULL,
    payload TEXT NOT NULL,
    next_run INTEGER NOT NULL
  );
`;

type Row = {
  id: number; queue: string; payload: string; status: Status; priority: number; run_at: number; attempts: number;
  max_attempts: number; lease_until: number | null; worker: string | null; last_error: string | null; result: string | null;
  created_at: number; finished_at: number | null;
};

const toJob = (r: Row): Job => ({
  id: r.id, queue: r.queue, payload: JSON.parse(r.payload), status: r.status, priority: r.priority, runAt: r.run_at,
  attempts: r.attempts, maxAttempts: r.max_attempts, leaseUntil: r.lease_until, worker: r.worker, lastError: r.last_error,
  result: r.result === null ? null : JSON.parse(r.result), createdAt: r.created_at, finishedAt: r.finished_at,
});

const QUEUE_NAME = /^[A-Za-z0-9_.:-]{1,64}$/;

export class Queue {
  readonly db: DatabaseSync;
  private readonly now: () => number;
  private readonly random: () => number;
  private readonly baseMs: number;
  private readonly capMs: number;

  constructor(path = ":memory:", options: QueueOptions = {}) {
    this.db = new DatabaseSync(path);
    // WAL lets readers and the writer work at the same time; the busy timeout
    // makes competing writers wait for the lock instead of failing.
    this.db.exec("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
    this.db.exec(SCHEMA);
    this.now = options.now ?? Date.now;
    this.random = options.random ?? Math.random;
    this.baseMs = options.backoffBaseMs ?? 1000;
    this.capMs = options.backoffCapMs ?? 60 * 60 * 1000;
  }

  close(): void {
    this.db.close();
  }

  enqueue(queue: string, payload: unknown, options: EnqueueOptions = {}): { job: Job; created: boolean } {
    if (!QUEUE_NAME.test(queue)) throw new RangeError("queue names are 1 to 64 letters, digits or . _ : -");
    const text = JSON.stringify(payload ?? null);
    if (text.length > 1_000_000) throw new RangeError("payload is larger than 1 MB");
    const maxAttempts = options.maxAttempts ?? 5;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 100) throw new RangeError("maxAttempts must be 1 to 100");
    const priority = options.priority ?? 0;
    if (!Number.isInteger(priority)) throw new RangeError("priority must be a whole number");
    const now = this.now();
    const runAt = options.runAt ?? now + Math.max(0, options.delayMs ?? 0);
    const row = this.db.prepare(`
      INSERT INTO jobs (queue, payload, status, priority, run_at, max_attempts, created_at, unique_key)
      VALUES (?, ?, 'queued', ?, ?, ?, ?, ?) ON CONFLICT (unique_key) DO NOTHING RETURNING *
    `).get(queue, text, priority, runAt, maxAttempts, now, options.uniqueKey ?? null) as Row | undefined;
    if (row) return { job: toJob(row), created: true };
    const existing = this.db.prepare("SELECT * FROM jobs WHERE unique_key = ?").get(options.uniqueKey ?? null) as Row;
    return { job: toJob(existing), created: false };
  }

  get(id: number): Job {
    const row = this.db.prepare("SELECT * FROM jobs WHERE id = ?").get(id) as Row | undefined;
    if (!row) throw new NotFoundError(`no job ${id}`);
    return toJob(row);
  }

  // Leases that ran out mean the worker died or stalled: put the job back, or
  // give up on it if that was its last attempt.
  reap(): number {
    const now = this.now();
    const expired = this.db.prepare(`
      UPDATE jobs SET
        status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
        run_at = ?1, worker = NULL, lease_until = NULL,
        last_error = 'lease expired: the worker stopped responding',
        finished_at = CASE WHEN attempts >= max_attempts THEN ?1 ELSE NULL END
      WHERE status = 'running' AND lease_until < ?1
    `).run(now);
    return Number(expired.changes);
  }

  // Takes the next ready job. One UPDATE ... RETURNING picks and leases it in a
  // single statement, so two workers can never claim the same job.
  claim(queue: string, worker: string, leaseMs = 30_000): Job | null {
    this.reap();
    const now = this.now();
    const row = this.db.prepare(`
      UPDATE jobs SET status = 'running', worker = ?1, lease_until = ?2, attempts = attempts + 1
      WHERE id = (
        SELECT id FROM jobs WHERE queue = ?3 AND status = 'queued' AND run_at <= ?4
        ORDER BY priority DESC, run_at, id LIMIT 1
      ) RETURNING *
    `).get(worker, now + leaseMs, queue, now) as Row | undefined;
    return row ? toJob(row) : null;
  }

  private owned(id: number, worker: string): Row {
    const row = this.db.prepare("SELECT * FROM jobs WHERE id = ?").get(id) as Row | undefined;
    if (!row) throw new NotFoundError(`no job ${id}`);
    if (row.status !== "running" || row.worker !== worker) {
      throw new LeaseLostError(`job ${id} is no longer leased to ${worker}`);
    }
    return row;
  }

  heartbeat(id: number, worker: string, leaseMs = 30_000): Job {
    this.owned(id, worker);
    this.db.prepare("UPDATE jobs SET lease_until = ? WHERE id = ?").run(this.now() + leaseMs, id);
    return this.get(id);
  }

  complete(id: number, worker: string, result: unknown = null): Job {
    this.owned(id, worker);
    this.db.prepare("UPDATE jobs SET status = 'done', result = ?, finished_at = ?, lease_until = NULL WHERE id = ?")
      .run(JSON.stringify(result ?? null), this.now(), id);
    return this.get(id);
  }

  // Exponential backoff with full jitter: a random wait between zero and
  // base * 2^(attempt - 1), capped. The randomness spreads out retries so a
  // failing dependency is not hit by every job at the same instant.
  backoff(attempt: number): number {
    const ceiling = Math.min(this.capMs, this.baseMs * 2 ** (attempt - 1));
    return Math.floor(this.random() * ceiling);
  }

  fail(id: number, worker: string, error: string): Job {
    const row = this.owned(id, worker);
    const message = String(error).slice(0, 2000);
    if (row.attempts >= row.max_attempts) {
      this.db.prepare("UPDATE jobs SET status = 'dead', last_error = ?, finished_at = ?, lease_until = NULL WHERE id = ?")
        .run(message, this.now(), id);
    } else {
      this.db.prepare("UPDATE jobs SET status = 'queued', last_error = ?, run_at = ?, worker = NULL, lease_until = NULL WHERE id = ?")
        .run(message, this.now() + this.backoff(row.attempts), id);
    }
    return this.get(id);
  }

  // Sends a dead job round again, with a fresh set of attempts.
  retry(id: number): Job {
    const job = this.get(id);
    if (job.status !== "dead") throw new LeaseLostError(`job ${id} is ${job.status}, not dead`);
    this.db.prepare("UPDATE jobs SET status = 'queued', attempts = 0, run_at = ?, finished_at = NULL WHERE id = ?").run(this.now(), id);
    return this.get(id);
  }

  dead(queue: string, limit = 100): Job[] {
    return (this.db.prepare("SELECT * FROM jobs WHERE queue = ? AND status = 'dead' ORDER BY finished_at DESC LIMIT ?")
      .all(queue, limit) as Row[]).map(toJob);
  }

  stats(queue: string) {
    const now = this.now();
    const counts = Object.fromEntries(
      (this.db.prepare("SELECT status, COUNT(*) AS n FROM jobs WHERE queue = ? GROUP BY status").all(queue) as { status: Status; n: number }[])
        .map((r) => [r.status, r.n]),
    );
    const oldest = this.db.prepare("SELECT MIN(run_at) AS t FROM jobs WHERE queue = ? AND status = 'queued' AND run_at <= ?")
      .get(queue, now) as { t: number | null };
    return {
      queue,
      queued: counts.queued ?? 0, running: counts.running ?? 0, done: counts.done ?? 0, dead: counts.dead ?? 0,
      // How long the oldest ready job has waited: the number to alert on.
      oldestReadyMs: oldest.t === null ? 0 : now - oldest.t,
    };
  }

  // Finished jobs are kept for a while for inspection, then removed.
  purge(olderThanMs: number): number {
    return Number(this.db.prepare("DELETE FROM jobs WHERE status = 'done' AND finished_at < ?").run(this.now() - olderThanMs).changes);
  }

  // ---- Recurring jobs ----

  schedule(name: string, cron: string, queue: string, payload: unknown = null): { name: string; nextRun: number } {
    const next = nextRun(parseCron(cron), new Date(this.now())).getTime();
    this.db.prepare(`
      INSERT INTO schedules (name, cron, queue, payload, next_run) VALUES (?, ?, ?, ?, ?)
      ON CONFLICT (name) DO UPDATE SET cron = excluded.cron, queue = excluded.queue, payload = excluded.payload, next_run = excluded.next_run
    `).run(name, cron, queue, JSON.stringify(payload ?? null), next);
    return { name, nextRun: next };
  }

  unschedule(name: string): boolean {
    return Number(this.db.prepare("DELETE FROM schedules WHERE name = ?").run(name).changes) > 0;
  }

  // Enqueues every schedule that is due. Each run's job has a unique key made of
  // the schedule name and its time, so several schedulers ticking at once, or a
  // tick repeated after a crash, still enqueue each run exactly once. After
  // downtime only the latest missed run is enqueued, rather than a flood.
  tick(): number {
    const now = this.now();
    const due = this.db.prepare("SELECT * FROM schedules WHERE next_run <= ?").all(now) as
      { name: string; cron: string; queue: string; payload: string; next_run: number }[];
    let enqueued = 0;
    for (const s of due) {
      const cron = parseCron(s.cron);
      let runAt = s.next_run;
      for (let next = nextRun(cron, new Date(runAt)).getTime(); next <= now; next = nextRun(cron, new Date(next)).getTime()) runAt = next;
      if (this.enqueue(s.queue, JSON.parse(s.payload), { runAt, uniqueKey: `schedule:${s.name}:${runAt}` }).created) enqueued++;
      this.db.prepare("UPDATE schedules SET next_run = ? WHERE name = ? AND next_run = ?")
        .run(nextRun(cron, new Date(Math.max(now, runAt))).getTime(), s.name, s.next_run);
    }
    return enqueued;
  }
}
