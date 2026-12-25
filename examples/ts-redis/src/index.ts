// Visits counted in Redis or Valkey, in TypeScript: the routes and answers
// of the Rust example in examples/redis (listed there), over
// `@wasmkeep/sdk/redis`.
//
// Why a retry is safe: the key comes from the caller's `Idempotency-Key`,
// and a script marks the key and raises the count only when the mark is
// new (`SET ... NX`), in one step on the server. A client resending, an
// event run again on another node, or this actor retrying after `timeout`
// or `unknown-outcome` all count the visit once. A `pipeline` of `SET NX`
// and `INCR` would not do: the `INCR` runs whether or not the `SET` did.
import { actors, defineActor, type ActorResponse } from "@wasmkeep/sdk";
import * as redis from "@wasmkeep/sdk/redis";

const BINDING = "cache";
/** One retry inside the event, as the Rust example. */
const ATTEMPTS = 2;
/** How long a key is remembered: a client resending later than this
 * counts again. */
const KEY_TTL_SECONDS = "86400";

/** KEYS[1] the visit's mark, KEYS[2] the count, KEYS[3] the recent keys;
 * ARGV[1] the key, ARGV[2] the mark's lifetime. Answers `{new, count}`. */
const COUNT =
  "if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[2]) then " +
  "local n = redis.call('INCR', KEYS[2]) " +
  "redis.call('LPUSH', KEYS[3], ARGV[1]) " +
  "redis.call('LTRIM', KEYS[3], 0, 4) " +
  "return {1, n} " +
  "end " +
  "return {0, tonumber(redis.call('GET', KEYS[2]) or '0')}";

/** Runs `call` again while its error says a second run is harmless:
 * `unavailable` (nothing was sent), or an unknown outcome, only because
 * every write here is keyed. Once an attempt's outcome is unknown, only a
 * success settles it. */
function withRetry<T>(call: () => T): T {
  let unknown: redis.RedisError | undefined;
  let last: unknown;
  for (let i = 0; i < ATTEMPTS; i++) {
    try {
      return call();
    } catch (e) {
      if (!(e instanceof redis.RedisError)) throw e;
      if (e.kind === "server" && !e.unknownOutcome) throw unknown ?? e;
      if (e.unknownOutcome) unknown ??= e;
      else if (e.safeToRetry) last = e;
      else throw unknown ?? e;
    }
  }
  throw unknown ?? last;
}

function failed(e: unknown): ActorResponse {
  if (!(e instanceof redis.RedisError)) throw e;
  if (e.kind === "server" && !e.unknownOutcome) return { status: 500, body: `${e.message}\n` };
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

function keys(page: string): [string, string] {
  return [`visits:${page}:count`, `visits:${page}:recent`];
}

function count(page: string, key: string): ActorResponse {
  const [counter, recent] = keys(page);
  const mark = `visits:${page}:key:${key}`;
  let reply: redis.Value;
  try {
    reply = withRetry(() => redis.command(BINDING, ["EVAL", COUNT, 3, mark, counter, recent, key, KEY_TTL_SECONDS]));
  } catch (e) {
    return failed(e);
  }
  const pair = (redis.asArray(reply) ?? []).map(redis.asInteger).filter((n) => n !== undefined);
  if (pair.length === 2) {
    return pair[0] === 1n ? { status: 201, body: `counted ${pair[1]}\n` } : { status: 200, body: `already counted ${pair[1]}\n` };
  }
  return { status: 500, body: `unexpected reply ${JSON.stringify(reply, (_, v) => (typeof v === "bigint" ? `${v}` : v))}\n` };
}

function show(page: string): ActorResponse {
  const [counter, recent] = keys(page);
  let replies: redis.Result[];
  try {
    // Reads change nothing: any failure is safe to retry.
    replies = withRetry(() =>
      redis.pipeline(BINDING, [
        ["GET", counter],
        ["LRANGE", recent, 0, -1],
      ]),
    );
  } catch (e) {
    return failed(e);
  }
  const first = replies[0];
  if (first !== undefined && !first.ok) return { status: 500, body: `${first.error}\n` };
  const total = first === undefined ? "0" : (redis.asString(first.value) ?? "0");
  let text = `total ${total}\n`;
  const items = replies[1];
  if (items !== undefined && items.ok) {
    for (const item of redis.asArray(items.value) ?? []) text += `${redis.asString(item) ?? ""}\n`;
  }
  return { status: 200, body: text };
}

const KEY = /^[A-Za-z0-9_-]{1,128}$/;

export default defineActor({
  fetch(req): ActorResponse {
    const page = actors.selfAddress().name;
    switch (`${req.method} ${req.path}`) {
      case "POST /visits": {
        const key = (req.headers["idempotency-key"] ?? "").trim();
        if (!KEY.test(key)) {
          return { status: 400, body: "an Idempotency-Key header of 1 to 128 letters, digits, - or _ is required\n" };
        }
        return count(page, key);
      }
      case "GET /visits":
        return show(page);
      default:
        return { status: 404, body: "no such route\n" };
    }
  },
});
