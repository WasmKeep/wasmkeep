// Stands in for `wasmkeep:connect/postgres` under node (scripts/test.mjs maps
// the import here): records each call, and answers what a test set, or
// throws the host's error the way the engines do (an Error with the WIT
// `error` as its `payload`).

export type Value = { tag: string; val?: unknown };
export interface Statement {
  sql: string;
  params: Value[];
  rows: boolean;
}
export interface Rows {
  columns: { name: string; typeOid: number }[];
  values: Value[][];
}
export type Outcome = { tag: "rows"; val: Rows } | { tag: "changed"; val: bigint };
export interface SqlError {
  sqlstate: string;
  message: string;
  detail?: string;
  statement?: number;
}
export interface Options {
  timeoutMs?: number;
}

class HostError extends Error {
  constructor(readonly payload: unknown) {
    super("host error");
  }
}

/** The calls seen, last last. */
export const calls: { fn: string; binding: string; sql?: string; params?: Value[]; statements?: Statement[]; options: Options }[] = [];
/** What the next call answers (or `error`: the payload it throws). */
export const next: { rows?: Rows; changed?: bigint; outcomes?: Outcome[]; error?: unknown } = {};

export function reset(): void {
  calls.length = 0;
  for (const k of Object.keys(next)) delete (next as Record<string, unknown>)[k];
}

function answer<T>(value: T | undefined, fallback: T): T {
  if (next.error !== undefined) throw new HostError(next.error);
  return value ?? fallback;
}

export function query(binding: string, sql: string, params: Value[], options: Options): Rows {
  calls.push({ fn: "query", binding, sql, params, options });
  return answer(next.rows, { columns: [], values: [] });
}

export function exec(binding: string, sql: string, params: Value[], options: Options): bigint {
  calls.push({ fn: "exec", binding, sql, params, options });
  return answer(next.changed, 0n);
}

export function batch(binding: string, statements: Statement[], options: Options): Outcome[] {
  calls.push({ fn: "batch", binding, statements, options });
  return answer(next.outcomes, []);
}
