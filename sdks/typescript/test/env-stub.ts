// Stands in for `wasmkeep:actor/env` under node (scripts/test.mjs maps the
// import here), for modules that import it beside the calls: nothing set but what a
// test sets.

const values = new Map<string, string>();
export function set(name: string, value: string | undefined): void {
  if (value === undefined) values.delete(name);
  else values.set(name, value);
}
export function get(name: string): string | undefined {
  return values.get(name);
}
