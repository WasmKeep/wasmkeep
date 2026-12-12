// Stands in for `wasmkeep:connect/postgres-transactions` under node
// (scripts/test.mjs maps the import here): records each call, and answers
// what a test set, or throws the host's error the way the engines do (an
// Error with the WIT `error` as its `payload`).

import type { Options, Rows, Value } from "./pg-stub";

class HostError extends Error {
  constructor(readonly payload: unknown) {
    super("host error");
  }
}

/** The calls seen, last last. */
export const calls: { fn: string; binding?: string; sql?: string; params?: Value[]; options?: Options }[] = [];
/** What the next call answers (or `error`: the payload it throws). */
export const next: { rows?: Rows; changed?: bigint; error?: unknown } = {};

export function reset(): void {
  calls.length = 0;
  for (const k of Object.keys(next)) delete (next as Record<string, unknown>)[k];
}

function answer<T>(value: T | undefined, fallback: T): T {
  if (next.error !== undefined) throw new HostError(next.error);
  return value ?? fallback;
}

export class Transaction {
  dropped = false;

  query(sql: string, params: Value[], options: Options): Rows {
    calls.push({ fn: "query", sql, params, options });
    return answer(next.rows, { columns: [], values: [] });
  }

  exec(sql: string, params: Value[], options: Options): bigint {
    calls.push({ fn: "exec", sql, params, options });
    return answer(next.changed, 0n);
  }

  commit(): void {
    calls.push({ fn: "commit" });
    answer(undefined, undefined);
  }

  rollback(): void {
    calls.push({ fn: "rollback" });
    answer(undefined, undefined);
  }

  [Symbol.dispose](): void {
    calls.push({ fn: "drop" });
    this.dropped = true;
  }
}

export function begin(binding: string, options: Options): Transaction {
  calls.push({ fn: "begin", binding, options });
  answer(undefined, undefined);
  return new Transaction();
}
