// Orders kept in PostgreSQL, in TypeScript: the routes and answers of the
// Rust example in examples/pg (listed there), over `@wasmkeep/sdk/pg`.
//
// Why a retry is safe: the key comes from the caller's `Idempotency-Key`,
// the insert is `ON CONFLICT (key) DO NOTHING`, and the customer's count
// moves only for a row that insert returned, in the same statement. A
// client resending, an event run again on another node, or this actor
// retrying after `timeout` or `unknown-outcome` all land the order once.
import { actors, defineActor, type ActorResponse } from "@wasmkeep/sdk";
import * as pg from "@wasmkeep/sdk/pg";

const BINDING = "main";
/** One retry inside the event, as the Rust example. */
const ATTEMPTS = 2;

const SCHEMA = [
  `CREATE TABLE IF NOT EXISTS wk_example_orders (
        key text PRIMARY KEY,
        customer text NOT NULL,
        item text NOT NULL,
        placed_at timestamptz NOT NULL DEFAULT now()
    )`,
  `CREATE TABLE IF NOT EXISTS wk_example_customers (
        customer text PRIMARY KEY,
        orders bigint NOT NULL
    )`,
];

const PLACE = `WITH new AS (
        INSERT INTO wk_example_orders (key, customer, item) VALUES ($1, $2, $3)
        ON CONFLICT (key) DO NOTHING
        RETURNING customer
    )
    INSERT INTO wk_example_customers (customer, orders) SELECT customer, 1 FROM new
    ON CONFLICT (customer) DO UPDATE SET orders = wk_example_customers.orders + 1`;

const STORED = "SELECT customer, item FROM wk_example_orders WHERE key = $1";

/** Runs `call` again while its error says a second run is harmless:
 * `unavailable` (nothing was sent), or an unknown outcome, only because
 * every write here is keyed. Once an attempt's outcome is unknown, only a
 * success settles it: a later `unavailable` or SQL error says nothing about
 * that attempt, so the unknown outcome is what fails. */
function withRetry<T>(call: () => T): T {
  let unknown: pg.PgError | undefined;
  let last: unknown;
  for (let i = 0; i < ATTEMPTS; i++) {
    try {
      return call();
    } catch (e) {
      if (!(e instanceof pg.PgError)) throw e;
      if (e.unknownOutcome) unknown ??= e;
      else if (e.safeToRetry) last = e;
      else throw unknown ?? e;
    }
  }
  throw unknown ?? last;
}

function failed(e: unknown): ActorResponse {
  if (!(e instanceof pg.PgError)) throw e;
  if (e.unknownOutcome) {
    return {
      status: 503,
      headers: { "retry-after": "1" },
      body: `outcome unknown (${e.message}): resend with the same Idempotency-Key\n`,
    };
  }
  if (e.safeToRetry) {
    return { status: 503, headers: { "retry-after": "1" }, body: `${e.message}: nothing was written\n` };
  }
  return { status: 500, body: `${e.message}\n` };
}

function setup(): ActorResponse {
  for (const sql of SCHEMA) {
    try {
      withRetry(() => pg.exec(BINDING, sql));
    } catch (e) {
      // Two actors creating the same table at once: one wins. The other can
      // see the table (42P07), its row type (42710), or the catalog row
      // (23505) already there.
      if (
        e instanceof pg.PgError &&
        (e.sqlstate === "23505" || e.sqlstate === "42P07" || e.sqlstate === "42710")
      )
        continue;
      return failed(e);
    }
  }
  return { status: 200, body: "ready\n" };
}

function place(customer: string, key: string, item: string): ActorResponse {
  const statements = [pg.execStmt(PLACE, [key, customer, item]), pg.queryStmt(STORED, [key])];
  let outcomes: pg.Outcome[];
  try {
    outcomes = withRetry(() => pg.batch(BINDING, statements));
  } catch (e) {
    return failed(e);
  }
  const first = outcomes[0];
  const stored = outcomes[1];
  const placed = first !== undefined && "changed" in first && first.changed === 1;
  const same =
    stored !== undefined &&
    "rows" in stored &&
    pg.get(stored, 0, "customer") === customer &&
    pg.get(stored, 0, "item") === item;
  if (placed) return { status: 201, body: `placed ${key}\n` };
  // A retry, or the client resending: the same answer as the first time.
  if (same) return { status: 200, body: `already placed ${key}\n` };
  return { status: 409, body: `key ${key} was used for another order\n` };
}

function list(customer: string): ActorResponse {
  let outcomes: pg.Outcome[];
  try {
    // Reads change nothing: any failure that sent nothing or may have run
    // is safe to retry.
    outcomes = withRetry(() =>
      pg.batch(BINDING, [
        pg.queryStmt("SELECT key, item FROM wk_example_orders WHERE customer = $1 ORDER BY placed_at, key", [customer]),
        pg.queryStmt("SELECT orders FROM wk_example_customers WHERE customer = $1", [customer]),
      ]),
    );
  } catch (e) {
    return failed(e);
  }
  let text = "";
  const orders = outcomes[0];
  if (orders !== undefined && "rows" in orders) {
    for (const o of pg.objects(orders)) text += `${o.key} ${o.item}\n`;
  }
  const totals = outcomes[1];
  const total = totals !== undefined && "rows" in totals ? (pg.get(totals, 0, "orders") ?? 0n) : 0n;
  return { status: 200, body: `${text}total ${total}\n` };
}

export default defineActor({
  fetch(req): ActorResponse {
    const customer = actors.selfAddress().name;
    const body = req.text(4096);
    if (body === undefined) return { status: 413, body: "the body is limited to 4 KiB\n" };
    switch (`${req.method} ${req.path}`) {
      case "POST /setup":
        return setup();
      case "POST /orders": {
        const key = (req.headers["idempotency-key"] ?? "").trim();
        const item = body.trim();
        if (key === "" || new TextEncoder().encode(key).length > 128) {
          return { status: 400, body: "an Idempotency-Key header of 1 to 128 bytes is required\n" };
        }
        if (item === "") return { status: 400, body: "the body names the item\n" };
        return place(customer, key, item);
      }
      case "GET /orders":
        return list(customer);
      default:
        return { status: 404, body: "no such route\n" };
    }
  },
});
