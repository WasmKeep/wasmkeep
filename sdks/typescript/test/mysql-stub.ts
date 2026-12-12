// Stands in for `wasmkeep:connect/mysql` under node (scripts/test.mjs maps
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
  columns: { name: string; typeCode: number; flags: number }[];
  values: Value[][];
}
export interface Changed {
  rows: bigint;
  lastInsertId?: bigint;
}
export type Outcome = { tag: "rows"; val: Rows } | { tag: "changed"; val: Changed };
export interface SqlError {
  code: number;
  sqlstate: string;
  message: string;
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
export const next: { rows?: Rows; changed?: Changed; outcomes?: Outcome[]; error?: unknown } = {};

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

export function exec(binding: string, sql: string, params: Value[], options: Options): Changed {
  calls.push({ fn: "exec", binding, sql, params, options });
  return answer(next.changed, { rows: 0n });
}

export function batch(binding: string, statements: Statement[], options: Options): Outcome[] {
  calls.push({ fn: "batch", binding, statements, options });
  return answer(next.outcomes, []);
}
