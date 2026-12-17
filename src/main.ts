import { Queue } from "./queue";
import { createApp } from "./server";

const port = Number(process.env.PORT ?? 4600);
const queue = new Queue(process.env.DATABASE_PATH ?? "relay.db");

// The scheduler and the lease reaper tick every second. Running several copies
// of this process is safe: schedule runs and leases are claimed atomically.
const timer = setInterval(() => {
  queue.tick();
  queue.reap();
}, 1000);

const server = createApp(queue).listen(port, () => console.log(`relay is listening on http://localhost:${port}`));

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => {
    clearInterval(timer);
    server.close(() => {
      queue.close();
      process.exit(0);
    });
  });
}
