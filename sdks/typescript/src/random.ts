// Randomness on QuickJS, the default engine, from the host.
//
// A component is a snapshot of the engine taken at the build, so an engine's own
// generator starts from the same state in every instance: each actor and each
// request of a front drew the same numbers from `Math.random`. Here the host seeds it,
// and gives the bytes of `crypto.getRandomValues` and `crypto.randomUUID`, which
// QuickJS lacks. StarlingMonkey has all three, right, and keeps its own.

import { getRandomBytes } from "wasi:random/random@0.2.12";

/** Puts the three on `scope` and its `math`, if the engine has no `crypto`, and
 * gives what each export calls first: from then on an event runs, not the build. */
export function install(scope: Record<string, unknown>, math: Math): () => void {
  if (scope.crypto !== undefined) return () => {};
  let awake = false;
  const engine = math.random;
  let seeded = false;
  let a = 0, b = 0, c = 0, d = 0;
  // sfc32: 32 bits from 128 of state.
  const next = (): number => {
    const out = (a + b + d) | 0;
    d = (d + 1) | 0;
    a = b ^ (b >>> 9);
    b = (c + (c << 3)) | 0;
    c = (((c << 21) | (c >>> 11)) + out) | 0;
    return out;
  };

  // In [0, 1), with 53 bits, from a generator that the host seeds in each instance
  // (the host itself for each number takes five times as long). While the component is
  // built there is no host, and the engine's own is all there is: packages may draw
  // then, and what they keep is the same in every instance.
  math.random = () => {
    if (!awake) return engine();
    if (!seeded) {
      [a, b, c, d] = new Int32Array(new Uint8Array(getRandomBytes(16n)).buffer);
      seeded = true;
    }
    return ((next() >>> 5) * 0x4000000 + (next() >>> 6)) / 0x20000000000000;
  };

  const draw = (name: string, length: number): Uint8Array => {
    if (awake) return new Uint8Array(getRandomBytes(BigInt(length)));
    throw new Error(`crypto.${name} was called while the component is built: every instance would have the same. Call it in a handler`);
  };
  scope.crypto = {
    getRandomValues<T extends ArrayBufferView>(array: T): T {
      if (!/^\[object (Big)?(Ui|I)nt\d+(Clamped)?Array\]$/.test(Object.prototype.toString.call(array))) {
        throw new TypeError("crypto.getRandomValues fills an array of integers, such as a Uint8Array");
      }
      const { buffer, byteOffset, byteLength } = array;
      if (byteLength > 65536) throw new RangeError("crypto.getRandomValues fills at most 65536 bytes");
      new Uint8Array(buffer, byteOffset, byteLength).set(draw("getRandomValues", byteLength));
      return array;
    },
    randomUUID(): string {
      const b = draw("randomUUID", 16);
      b[6] = (b[6] & 0x0f) | 0x40; // version 4
      b[8] = (b[8] & 0x3f) | 0x80;
      const hex = Array.from(b, (v) => v.toString(16).padStart(2, "0")).join("");
      return [[0, 8], [8, 12], [12, 16], [16, 20], [20, 32]].map(([from, to]) => hex.slice(from, to)).join("-");
    },
  };
  return () => {
    awake = true;
  };
}

/** Each export of a component calls this first. */
export const wake = install(globalThis as Record<string, unknown>, Math);
