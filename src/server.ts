// An HTTP API, so workers in any language can use the queue: they claim jobs,
// heartbeat while working, and report success or failure.
//
//   POST /queues/:queue/jobs     enqueue { payload, delayMs?, priority?, maxAttempts?, uniqueKey? }
//   POST /queues/:queue/claim    { worker, leaseMs? } -> the job, or 204 when there is nothing to do
//   GET  /queues/:queue/stats    counts and the age of the oldest ready job
//   GET  /queues/:queue/dead     jobs that ran out of attempts
//   GET  /jobs/:id               one job
//   POST /jobs/:id/heartbeat     { worker, leaseMs? }
//   POST /jobs/:id/complete      { worker, result? }
//   POST /jobs/:id/fail          { worker, error }
//   POST /jobs/:id/retry         send a dead job round again
//   PUT  /schedules/:name        { cron, queue, payload? }

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { LeaseLostError, NotFoundError, type Queue } from "./queue";

class HttpError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > 2_000_000) throw new HttpError(413, "request body is too large");
    chunks.push(chunk as Buffer);
  }
  try {
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
    if (typeof body === "object" && body !== null && !Array.isArray(body)) return body;
  } catch {
    // Fall through.
  }
  throw new HttpError(400, "body must be a JSON object");
}

const text = (v: unknown, name: string): string => {
  if (typeof v !== "string" || v.length === 0 || v.length > 200) throw new HttpError(400, `${name} must be a string`);
  return v;
};
const optionalInt = (v: unknown, name: string): number | undefined => {
  if (v === undefined) return undefined;
  if (typeof v !== "number" || !Number.isInteger(v)) throw new HttpError(400, `${name} must be a whole number`);
  return v;
};

export function createApp(queue: Queue): Server {
  async function route(req: IncomingMessage): Promise<[number, unknown]> {
    const parts = new URL(req.url ?? "/", "http://localhost").pathname.split("/").filter(Boolean).map(decodeURIComponent);
    const method = req.method ?? "GET";
    const [root, id, action] = parts;

    if (root === "queues" && parts.length === 3) {
      if (method === "POST" && action === "jobs") {
        const body = await readJson(req);
        const { job, created } = queue.enqueue(id, body.payload, {
          delayMs: optionalInt(body.delayMs, "delayMs"),
          priority: optionalInt(body.priority, "priority"),
          maxAttempts: optionalInt(body.maxAttempts, "maxAttempts"),
          uniqueKey: body.uniqueKey === undefined ? undefined : text(body.uniqueKey, "uniqueKey"),
        });
        return [created ? 201 : 200, job];
      }
      if (method === "POST" && action === "claim") {
        const body = await readJson(req);
        const job = queue.claim(id, text(body.worker, "worker"), optionalInt(body.leaseMs, "leaseMs"));
        return job ? [200, job] : [204, null];
      }
      if (method === "GET" && action === "stats") return [200, queue.stats(id)];
      if (method === "GET" && action === "dead") return [200, { jobs: queue.dead(id) }];
    }
    if (root === "jobs" && /^\d+$/.test(id ?? "")) {
      const jobId = Number(id);
      if (method === "GET" && parts.length === 2) return [200, queue.get(jobId)];
      if (method === "POST" && parts.length === 3) {
        const body = await readJson(req);
        if (action === "heartbeat") return [200, queue.heartbeat(jobId, text(body.worker, "worker"), optionalInt(body.leaseMs, "leaseMs"))];
        if (action === "complete") return [200, queue.complete(jobId, text(body.worker, "worker"), body.result)];
        if (action === "fail") return [200, queue.fail(jobId, text(body.worker, "worker"), String(body.error ?? "failed"))];
        if (action === "retry") return [200, queue.retry(jobId)];
      }
    }
    if (root === "schedules" && parts.length === 2 && method === "PUT") {
      const body = await readJson(req);
      return [200, queue.schedule(id, text(body.cron, "cron"), text(body.queue, "queue"), body.payload)];
    }
    throw new HttpError(404, "not found");
  }

  return createServer((req, res) => {
    route(req)
      .then(([status, body]) => send(res, status, body))
      .catch((error: unknown) => {
        if (error instanceof HttpError) return send(res, error.status, { error: error.message });
        if (error instanceof NotFoundError) return send(res, 404, { error: error.message });
        if (error instanceof LeaseLostError) return send(res, 409, { error: error.message });
        if (error instanceof RangeError || error instanceof SyntaxError) return send(res, 400, { error: error.message });
        console.error(error);
        send(res, 500, { error: "internal error" });
      });
  });
}

function send(res: ServerResponse, status: number, body: unknown): void {
  if (status === 204) {
    res.writeHead(204).end();
    return;
  }
  res.writeHead(status, { "content-type": "application/json; charset=utf-8" });
  res.end(JSON.stringify(body));
}
