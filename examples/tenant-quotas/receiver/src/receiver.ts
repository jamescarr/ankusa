// Receive what both Ankusa nodes send: every hook of the `orders` source on
// POST /hooks, every lifecycle event on POST /lifecycle, and every dead letter
// the DLQ reaper publishes before it evicts it (the overflow sink) on POST
// /dead.
//
// All three sinks sign (Standard Webhooks) with the same secret, so the
// receiver refuses anything it cannot verify: `receiveDelivery` from the
// `ankusa` SDK does the verification and the header parsing. A lifecycle
// event's body is a CloudEvents 1.0 structured-mode event, which
// `decodeLifecycle` reads; the tenant is its `subject`. A dead letter is the
// hook itself, plus what its delivery died with in `x-ankusa-dead-*` headers
// (no SDK has accessors for them, so they are read off the request).
//
// The tenant `dead-co` stands for a customer whose endpoint is gone: its hooks
// are answered `410`, which Ankusa takes as permanent, so each one dies on its
// first attempt.
//
// One line per delivery, which `run.sh` reads:
//   hook tenant=<x-ankusa-tenant> id=<x-ankusa-id> replay=<x-ankusa-replay-id or none>
//   gone tenant=<x-ankusa-tenant> id=<x-ankusa-id>
//   event type=<type> subject=<subject>
//   dead tenant=<x-ankusa-tenant> id=<x-ankusa-id> sink=<x-ankusa-dead-sink> class=<x-ankusa-dead-error-class> attempts=<x-ankusa-dead-attempts>
import { type IncomingHttpHeaders, createServer } from "node:http";

import { InvalidSignatureError, MissingHookIdError, decodeLifecycle, receiveDelivery } from "ankusa";

const port = Number(process.env.PORT ?? "3000");
const secret = process.env.SINK_WHSEC;
if (secret === undefined || secret === "") {
  console.error("SINK_WHSEC is required: the sinks' secret, to verify deliveries");
  process.exit(1);
}

// The tenant whose endpoint answers every hook `410 Gone`.
const DEAD_TENANT = "dead-co";
const PATHS = new Set(["/hooks", "/lifecycle", "/dead"]);

// One header's value, `none` when the request has none.
function header(headers: IncomingHttpHeaders, name: string): string {
  const value = headers[name];
  return (Array.isArray(value) ? value[0] : value) ?? "none";
}

const server = createServer((req, res) => {
  const chunks: Buffer[] = [];
  req.on("data", (chunk: Buffer) => chunks.push(chunk));
  req.on("end", () => {
    if (req.method !== "POST" || req.url === undefined || !PATHS.has(req.url)) {
      res.writeHead(404).end();
      return;
    }

    const body = Buffer.concat(chunks);
    try {
      const delivery = receiveDelivery({ headers: req.headers, body, secrets: secret });
      const tenant = delivery.tenant ?? "none";
      if (req.url === "/hooks" && tenant === DEAD_TENANT) {
        console.log(`gone tenant=${tenant} id=${delivery.id}`);
        res.writeHead(410).end();
        return;
      }
      if (req.url === "/hooks") {
        console.log(`hook tenant=${tenant} id=${delivery.id} replay=${delivery.replayId ?? "none"}`);
      } else if (req.url === "/dead") {
        console.log(
          `dead tenant=${tenant} id=${delivery.id}` +
            ` sink=${header(req.headers, "x-ankusa-dead-sink")}` +
            ` class=${header(req.headers, "x-ankusa-dead-error-class")}` +
            ` attempts=${header(req.headers, "x-ankusa-dead-attempts")}`,
        );
      } else {
        const event = decodeLifecycle(body);
        console.log(`event type=${event.type} subject=${event.subject}`);
      }
      res.writeHead(204).end();
    } catch (error) {
      if (error instanceof InvalidSignatureError) {
        console.log(`refused: ${error.message}`);
        res.writeHead(401).end();
      } else if (error instanceof MissingHookIdError) {
        res.writeHead(400).end();
      } else {
        throw error;
      }
    }
  });
});

server.listen(port, "0.0.0.0", () => {
  console.log(`receiver listening on :${port} (/hooks, /lifecycle, /dead)`);
});

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => server.close(() => process.exit(0)));
}
