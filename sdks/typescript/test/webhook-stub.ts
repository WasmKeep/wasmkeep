import type { Verified } from "../src/webhook";

export const stub = { args: [] as unknown[], result: {} as Verified, error: "" };

export function verify(...args: unknown[]): Verified {
  stub.args = args;
  if (stub.error) throw Object.assign(new Error(), { payload: stub.error });
  return stub.result;
}
