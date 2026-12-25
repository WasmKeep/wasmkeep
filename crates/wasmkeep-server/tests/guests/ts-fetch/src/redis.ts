// `GET /redis/<question>?<key>`: what every SDK's Redis client must answer
// alike (../../redis-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).
import * as redis from "@wasmkeep/sdk/redis";
import { bytes } from "./script";

const SCRIPT = "return {1, redis.error_reply('ERR inner'), {'x', {}}, false}";
const yes = (b: boolean) => (b ? "yes" : "no");

function said(v: redis.Value): string {
  switch (v.tag) {
    case "nil":
      return "nil";
    case "bulk":
      return `bulk ${[...bytes(v.val)].map((b) => b.toString(16).padStart(2, "0")).join("")}`;
    case "array":
      return `[${v.val.map(said).join(", ")}]`;
    default:
      return `${v.tag} ${v.val}`;
  }
}

const several = (r: redis.Result[]) => r.map((o) => (o.ok ? said(o.value) : `error ${o.error}`)).join(" ; ");

/** Answers `question` (the path after /redis/) on `key`. */
export function answer(question: string, key: string): string {
  const n = `${key}.n`;
  const one = (...args: redis.Command) => said(redis.command("main", args));
  const questions: Record<string, () => string> = {
    set: () => one("SET", key, "déjà", "NX"),
    get: () => one("GET", key),
    incr: () => one("INCR", key),
    count: () => one("GET", n),
    script: () => one("EVAL", SCRIPT, 0),
    "script-fails": () => one("eval", "return redis.error_reply('MINE no')", 0),
    refused: () => one("BLPOP", key, 0),
    nowhere: () => said(redis.command("nowhere", ["GET", key])),
    down: () => said(redis.command("down", ["GET", key])),
    large: () => one("EVAL", "local t = {} for i = 1, 1000 do t[i] = i end return t", 0),
    pipeline: () =>
      several(redis.pipeline("main", [["SET", n, 40], ["INCRBY", n, 2n], ["INCR", key], ["GET", "langs.missing"]])),
    atomic: () => several(redis.atomic("main", [["INCR", n], ["EXPIRE", n, 60], ["INCR", key]])),
    "atomic-refused": () => several(redis.atomic("main", [["INCR", n], ["SET", n]])),
  };
  if (!(question in questions)) return "no such question";
  try {
    return questions[question]();
  } catch (e) {
    if (!(e instanceof redis.RedisError)) throw e;
    return `${e.kind} ${yes(e.unknownOutcome)} ${yes(e.safeToRetry)}: ${e.message}`;
  }
}
