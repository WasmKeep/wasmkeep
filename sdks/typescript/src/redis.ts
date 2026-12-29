/**
 * Redis and Valkey through a binding the app declares (ADR 0032): one
 * command (`command`), several in one round trip (`pipeline`), or several
 * run together as `MULTI` ... `EXEC` (`atomic`), on a connection the node
 * keeps in a pool. The guest names the binding (`[connections.cache]` with
 * `kind = "redis"` in `wasmkeep.toml`); the node holds the URL and its
 * password, and never hands them to the guest.
 *
 * ```ts
 * import * as redis from "@wasmkeep/sdk/redis";
 *
 * // A write keyed by the caller's request: run again after an unknown
 * // outcome, it lands once.
 * redis.command("cache", ["SET", `session:${id}`, token, "NX", "EX", 3600]);
 * const name = redis.asString(redis.command("cache", ["HGET", "user:1", "name"]));
 *
 * const [visits] = redis.atomic("cache", [
 *   ["INCR", "visits"],
 *   ["EXPIRE", "visits", 60],
 * ]);
 * ```
 *
 * Replies come back as a {@link Value} tree. **What an error means**
 * ({@link RedisError}): `safeToRetry` when nothing of the call reached the
 * server (`unavailable`); `unknownOutcome` when what it changes may have
 * happened (`server` for scripts and functions only, `timeout`, `unknown-outcome`, `too-large`).
 * A script or function can write before returning an error.
 * The host never sends a command twice. A retry is the caller's, and a
 * write retried after an unknown outcome must be keyed (`SET key value NX`).
 *
 * A module of its own, never re-exported by `@wasmkeep/sdk` or
 * `@wasmkeep/sdk/front`: a component that does not import it imports no
 * `wasmkeep:connect/redis`, and one that calls Redis alone imports no
 * PostgreSQL. One that does is deployed only once every node of the app
 * carries the Redis connector (WasmKeep 0.14).
 *
 * @module
 */

import * as wk from "wasmkeep:connect/redis@0.1.0";
import { own } from "./bytes";

/** One node of a reply as the host sends it (`{ tag: "array", val: 2 }`). */
export type Node = wk.Node;

/** A reply, rebuilt from the flat nodes the host sends:
 * - `nil`: a nil bulk string or array (a key that does not exist);
 * - `status`: a simple string, `OK`, `PONG`;
 * - `integer`: a `bigint`;
 * - `double`, `boolean`: RESP3's, for a later release;
 * - `bulk`: a bulk string's bytes, as the server stored them (not always
 *   UTF-8: {@link asString} decodes them);
 * - `array`: its items;
 * - `map`: key and value pairs, in the server's order;
 * - `error`: an error inside an array (a script's table). */
export type Value =
  | { tag: "nil" }
  | { tag: "status"; val: string }
  | { tag: "integer"; val: bigint }
  | { tag: "double"; val: number }
  | { tag: "boolean"; val: boolean }
  | { tag: "bulk"; val: Uint8Array }
  | { tag: "array"; val: Value[] }
  | { tag: "map"; val: [Value, Value][] }
  | { tag: "error"; val: string };

/** One argument: a string (sent as UTF-8), bytes, or a finite number or a
 * `bigint` (sent as its decimal text: `["EXPIRE", "k", 60]`). */
export type Arg = string | Uint8Array | number | bigint;

/** One command, its name first: `["SET", "k", "v", "NX"]`. */
export type Command = readonly Arg[];

/** What one command of a `pipeline` or an `atomic` answered: its reply,
 * or the server's error (`WRONGTYPE ...`), which is that command's alone. */
export type Result = { ok: true; value: Value } | { ok: false; error: string };

/** What a call takes. */
export interface Options {
  /** Milliseconds; default 2,000, never past the event's deadline. */
  timeoutMs?: number;
}

/** The kinds of {@link RedisError}. */
export const REDIS_ERROR_KINDS = ["server", "not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large"] as const;

/** One of {@link REDIS_ERROR_KINDS}. */
export type RedisErrorKind = (typeof REDIS_ERROR_KINDS)[number];

/** Why a call failed (ADR 0032, section 10).
 * - `server`: the server answered an error to `command` (`WRONGTYPE ...`);
 *   a plain command did not run. A script or function may have written.
 *   Its text, as a `pipeline`'s or an `atomic`'s
 *   error result's and an `error` node's, is the server's first word (when
 *   it is 1 to 16 letters `A-Z`, else `ERR`) and the node's own text
 *   (`WRONGTYPE wrong kind of value for the command; the server's text is
 *   in the node's log`): match on the first word, never on the rest;
 * - `not-allowed`: the binding does not exist, is not a Redis binding, this
 *   class is not listed, it has no URL, or the command was refused before
 *   anything was sent (a blocking command, one that changes the
 *   connection). In `atomic`, the server refused the block or a command
 *   while queueing: none of it ran;
 * - `unavailable`: nothing of the call ran (`pool busy`, `node busy`,
 *   `not held`, the connect failed, or the server refused an `atomic`
 *   block for now): safe to retry;
 * - `timeout`: the deadline passed after the call was sent: an unknown
 *   outcome;
 * - `unknown-outcome`: the connection broke once a byte may have left. In
 *   `atomic`, the block ran whole or not at all;
 * - `too-large`: the request or the answer passed a limit. A request over
 *   a limit is not sent; an answer over a limit is read after the
 *   commands ran: what they change happened, only the replies are lost.
 *
 * `kind` is a `string`, so that a kind from a newer host passes through;
 * `known` narrows it. */
export class RedisError extends Error {
  constructor(
    readonly kind: string,
    /** The host's text (for `server`, the server's error). */
    readonly detail: string,
    private readonly script = false,
  ) {
    super(describe(kind, detail));
    this.name = "RedisError";
  }

  /** What the call changes may have happened: run it again only if it is
   * keyed, so that a second run changes nothing. */
  get unknownOutcome(): boolean {
    return (this.kind === "server" && this.script) || this.kind === "timeout" || this.kind === "unknown-outcome" || this.kind === "too-large";
  }

  /** Nothing of the call reached the server (`unavailable`): running it
   * again cannot run it twice. */
  get safeToRetry(): boolean {
    return this.kind === "unavailable";
  }

  /** `kind` when it is one of {@link REDIS_ERROR_KINDS}, else `undefined`. */
  get known(): RedisErrorKind | undefined {
    return (REDIS_ERROR_KINDS as readonly string[]).includes(this.kind) ? (this.kind as RedisErrorKind) : undefined;
  }
}

function describe(kind: string, detail: string): string {
  switch (kind) {
    case "server":
      return `server: ${detail}`;
    case "not-allowed":
      return `not allowed: ${detail}`;
    case "unavailable":
      return `unavailable: ${detail}`;
    case "timeout":
      return "timeout: the call may have run";
    case "unknown-outcome":
      return `unknown outcome: ${detail}`;
    case "too-large":
      return "too large: the commands may have run";
    default:
      return detail ? `${kind}: ${detail}` : kind;
  }
}

/** A host error (`payload`: the WIT `error` for `command`, a
 * `connect-error` for `pipeline` and `atomic`) as a {@link RedisError};
 * anything else as it is. Exported for the tests. */
export function lifted(e: unknown, name?: Uint8Array): unknown {
  const p = (e as { payload?: { tag?: unknown; val?: unknown } }).payload;
  if (!p || typeof p.tag !== "string") return e;
  if (p.tag === "server") {
    const script = name !== undefined && name.length <= 10 && /^(EVAL|EVALSHA|FCALL)(_RO)?$/i.test(String.fromCharCode(...name));
    return new RedisError("server", typeof p.val === "string" ? p.val : "", script);
  }
  const c = (p.tag === "connect" ? p.val : p) as { tag?: unknown; val?: unknown } | undefined;
  if (!c || typeof c.tag !== "string") return e;
  return new RedisError(c.tag, typeof c.val === "string" ? c.val : "");
}

function host<T>(f: () => T, name?: Uint8Array): T {
  try {
    return f();
  } catch (e) {
    throw lifted(e, name);
  }
}

const encoder = new TextEncoder();

/** An argument as bytes. Exported for the tests. */
export function toBytes(a: Arg): Uint8Array {
  if (typeof a === "string") return encoder.encode(a);
  if (typeof a === "bigint") return encoder.encode(a.toString());
  if (typeof a === "number") {
    if (!Number.isFinite(a)) throw new RangeError(`not a finite number: ${a}`);
    return encoder.encode(String(a));
  }
  // Any realm's bytes, as `blobs` and `pg` accept them.
  if (ArrayBuffer.isView(a)) return new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
  throw new TypeError(`not a command argument: ${typeof a}`);
}

function wireCommand(c: Command): Uint8Array[] {
  return c.map(toBytes);
}

/** Rebuilds the tree of `nodes` (ADR 0032, section 4: an `array(n)` or
 * `map(n)` is followed by its n children, 2n for a map). A list cut short
 * reads as far as it goes; no nodes read as nil. Iterative, so a deeply
 * nested reply cannot exhaust the engine's stack. */
export function fromNodes(nodes: readonly Node[]): Value {
  if (nodes.length === 0) return { tag: "nil" };
  // Open arrays and maps: what they hold so far, and how many values they
  // still take (a map takes two per pair).
  const open: { value: Value; items: Value[]; left: number }[] = [];
  let root: Value | undefined;
  for (let at = 0; at < nodes.length && root === undefined; at++) {
    const n = nodes[at]!;
    let v: Value;
    switch (n.tag) {
      case "nil":
        v = { tag: "nil" };
        break;
      case "array":
      case "map": {
        const items: Value[] = [];
        const value: Value = n.tag === "array" ? { tag: "array", val: items } : { tag: "map", val: [] };
        const left = n.tag === "array" ? n.val : n.val * 2;
        if (left > 0) {
          open.push({ value, items, left });
          continue;
        }
        v = value;
        break;
      }
      case "bulk":
        v = { tag: "bulk", val: own(n.val) };
        break;
      default:
        v = { tag: n.tag, val: n.val } as Value;
    }
    // Place `v`, closing every container it fills.
    for (;;) {
      const top = open[open.length - 1];
      if (top === undefined) {
        root = v;
        break;
      }
      top.items.push(v);
      if (--top.left > 0) break;
      open.pop();
      v = close(top);
    }
  }
  if (root !== undefined) return root;
  // Cut short: close what is open, innermost first.
  let v: Value | undefined;
  while (open.length > 0) {
    const top = open.pop()!;
    if (v !== undefined) top.items.push(v);
    v = close(top);
  }
  return v ?? { tag: "nil" };
}

function close(c: { value: Value; items: Value[] }): Value {
  if (c.value.tag !== "map") return c.value;
  const pairs: [Value, Value][] = [];
  for (let i = 0; i < c.items.length; i += 2) pairs.push([c.items[i]!, c.items[i + 1] ?? { tag: "nil" }]);
  c.value.val = pairs;
  return c.value;
}

function results(replies: ({ tag: "ok"; val: wk.Reply } | { tag: "err"; val: string })[]): Result[] {
  return replies.map((r) => (r.tag === "ok" ? { ok: true, value: fromNodes(r.val.nodes) } : { ok: false, error: r.val }));
}

function wireOptions(o: Options): wk.Options {
  return o.timeoutMs === undefined ? {} : { timeoutMs: o.timeoutMs };
}

/** One command, `["SET", "k", "v", "NX"]`: its reply. Throws a
 * {@link RedisError} (`server` when the server answered an error). */
export function command(binding: string, args: Command, options: Options = {}): Value {
  const wire = wireCommand(args);
  return fromNodes(host(() => wk.command(binding, wire, wireOptions(options)), wire[0]).nodes);
}

/** Several commands in one round trip, in order, not atomic: another
 * client's command can run between two of them. One result each: its
 * reply, or the server's error. A refused command refuses the whole call
 * before anything is sent. At most 100 commands. Throws a
 * {@link RedisError}. */
export function pipeline(binding: string, commands: readonly Command[], options: Options = {}): Result[] {
  const wire = commands.map(wireCommand);
  return results(host(() => wk.pipeline(binding, wire, wireOptions(options))));
}

/** Several commands as `MULTI` ... `EXEC`: run together, with no other
 * client's command between them. One result each. As in Redis, a command
 * that fails at run time does not undo the others; one refused while
 * queueing runs none of them (`not-allowed`). At most 100 commands.
 * Throws a {@link RedisError}. */
export function atomic(binding: string, commands: readonly Command[], options: Options = {}): Result[] {
  const wire = commands.map(wireCommand);
  return results(host(() => wk.atomic(binding, wire, wireOptions(options))));
}

const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** A bulk or status string as UTF-8 text; `undefined` for any other reply,
 * or bytes that are not UTF-8. */
export function asString(v: Value): string | undefined {
  if (v.tag === "status") return v.val;
  if (v.tag !== "bulk") return undefined;
  try {
    return decoder.decode(v.val);
  } catch {
    return undefined;
  }
}

/** A bulk string's bytes, else `undefined`. */
export function asBytes(v: Value): Uint8Array | undefined {
  return v.tag === "bulk" ? v.val : undefined;
}

/** An integer reply, else `undefined`. */
export function asInteger(v: Value): bigint | undefined {
  return v.tag === "integer" ? v.val : undefined;
}

/** An array reply's items, else `undefined`. */
export function asArray(v: Value): Value[] | undefined {
  return v.tag === "array" ? v.val : undefined;
}

/** Whether the reply is nil (a key that does not exist). */
export function isNil(v: Value): boolean {
  return v.tag === "nil";
}
