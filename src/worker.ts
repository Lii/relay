// Runs jobs from a queue in this process: claims up to `concurrency` at a time,
// keeps their leases alive while they run, and records success or failure.
// stop() finishes what is in flight before it resolves.

import { LeaseLostError, type Job, type Queue } from "./queue";

export interface JobContext {
  attempt: number;
  job: Job;
  // Aborted when the worker is asked to stop, so long jobs can give up cleanly.
  signal: AbortSignal;
}

export type Handler = (payload: any, context: JobContext) => Promise<unknown> | unknown;

export interface WorkerOptions {
  name?: string;
  concurrency?: number;
  leaseMs?: number;
  // How long to wait between polls when the queue is empty.
  idleMs?: number;
}

export class Worker {
  readonly name: string;
  private readonly concurrency: number;
  private readonly leaseMs: number;
  private readonly idleMs: number;
  private running = false;
  private readonly inFlight = new Set<Promise<void>>();
  private readonly abort = new AbortController();
  private loop: Promise<void> | null = null;
  private wake: (() => void) | null = null;
  processed = 0;
  failed = 0;

  constructor(private readonly queue: Queue, private readonly queueName: string, private readonly handler: Handler, options: WorkerOptions = {}) {
    this.name = options.name ?? `worker-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
    this.concurrency = options.concurrency ?? 4;
    this.leaseMs = options.leaseMs ?? 30_000;
    this.idleMs = options.idleMs ?? 500;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loop = this.run();
  }

  private async run(): Promise<void> {
    while (this.running) {
      if (this.inFlight.size >= this.concurrency) {
        await Promise.race(this.inFlight);
        continue;
      }
      const job = this.queue.claim(this.queueName, this.name, this.leaseMs);
      if (!job) {
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, this.idleMs);
          this.wake = () => {
            clearTimeout(timer);
            resolve();
          };
        });
        continue;
      }
      const task = this.execute(job).finally(() => this.inFlight.delete(task));
      this.inFlight.add(task);
    }
  }

  private async execute(job: Job): Promise<void> {
    // Renew the lease at a third of its length, so one missed beat is not fatal.
    const beat = setInterval(() => {
      try {
        this.queue.heartbeat(job.id, this.name, this.leaseMs);
      } catch {
        // The lease is gone; the final complete or fail will report it.
      }
    }, Math.max(10, this.leaseMs / 3));
    try {
      const result = await this.handler(job.payload, { attempt: job.attempts, job, signal: this.abort.signal });
      this.queue.complete(job.id, this.name, result ?? null);
      this.processed++;
    } catch (error) {
      if (error instanceof LeaseLostError) return;
      this.failed++;
      try {
        this.queue.fail(job.id, this.name, error instanceof Error ? error.message : String(error));
      } catch (lost) {
        if (!(lost instanceof LeaseLostError)) throw lost;
      }
    } finally {
      clearInterval(beat);
    }
  }

  // Stops claiming new jobs and waits for the ones already running.
  async stop(): Promise<void> {
    this.running = false;
    this.wake?.();
    this.abort.abort();
    await this.loop;
    await Promise.allSettled(this.inFlight);
  }
}
