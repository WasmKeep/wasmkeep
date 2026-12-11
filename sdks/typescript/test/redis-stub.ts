// Stands in for `wasmkeep:connect/redis` under node (scripts/test.mjs maps
// the import here): records each call, and answers what a test set, or
// throws the host's error the way the engines do (an Error with the WIT
// `error`, or for `pipeline` and `atomic` the `connect-error`, as its
// `payload`).

export type Node = { tag: string; val?: unknown };
export interface Reply {
  nodes: Node[];
}
export type Result<T, E> = { tag: "ok"; val: T } | { tag: "err"; val: E };
export interface Options {
  timeoutMs?: number;
}

class HostError extends Error {
  constructor(readonly payload: unknown) {
    super("host error");
  }
}

/** The calls seen, last last. */
export const calls: { fn: string; binding: string; commands: Uint8Array[][]; options: Options }[] = [];
/** What the next call answers (or `error`: the payload it throws). */
export const next: { reply?: Reply; results?: Result<Reply, string>[]; error?: unknown } = {};

export function reset(): void {
  calls.length = 0;
  for (const k of Object.keys(next)) delete (next as Record<string, unknown>)[k];
}

function answer<T>(value: T | undefined, fallback: T): T {
  if (next.error !== undefined) throw new HostError(next.error);
  return value ?? fallback;
}

export function command(binding: string, args: Uint8Array[], options: Options): Reply {
  calls.push({ fn: "command", binding, commands: [args], options });
  return answer(next.reply, { nodes: [{ tag: "nil" }] });
}

export function pipeline(binding: string, commands: Uint8Array[][], options: Options): Result<Reply, string>[] {
  calls.push({ fn: "pipeline", binding, commands, options });
  return answer(next.results, []);
}

export function atomic(binding: string, commands: Uint8Array[][], options: Options): Result<Reply, string>[] {
  calls.push({ fn: "atomic", binding, commands, options });
  return answer(next.results, []);
}
