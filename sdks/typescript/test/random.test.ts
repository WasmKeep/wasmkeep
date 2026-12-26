// Randomness on an engine without `crypto` (QuickJS): from the host, once an event
// runs. That two instances draw different numbers is asked of real components
// (`random` in crates/wasmkeep-server/tests/languages.rs).

import { test } from "node:test";
import assert from "node:assert/strict";
import { install } from "../src/random";

/** An engine as a snapshot leaves it: its generator always gives the same. */
function engine() {
  const math = { random: () => 0.25 } as Math;
  const scope: Record<string, unknown> = {};
  return { math, scope, wake: install(scope, math), crypto: () => scope.crypto as Crypto };
}

test("a number is the engine's at the build and the host's in an event", () => {
  const e = engine();
  const kept = e.math.random; // as a package that keeps the function does
  assert.equal(kept(), 0.25);
  e.wake();
  const drawn = Array.from({ length: 1000 }, () => kept());
  assert(drawn.every((n) => n >= 0 && n < 1));
  assert.equal(new Set(drawn).size, 1000);
  const mean = drawn.reduce((a, b) => a + b) / 1000;
  assert(mean > 0.4 && mean < 0.6, `mean ${mean}`);
});

test("random bytes fill the view that is given, and no more", () => {
  const e = engine();
  e.wake();
  const whole = new Uint8Array(40);
  const part = new Uint32Array(whole.buffer, 8, 4);
  assert.equal(e.crypto().getRandomValues(part), part);
  assert(part.some((v) => v !== 0));
  assert(whole.subarray(0, 8).every((v) => v === 0) && whole.subarray(24).every((v) => v === 0));
  assert.throws(() => e.crypto().getRandomValues(new Float64Array(1)), /array of integers/);
  assert.throws(() => e.crypto().getRandomValues(new Uint8Array(65537)), /65536/);
});

test("a UUID is one of version 4, and each is another", () => {
  const e = engine();
  e.wake();
  const ids = Array.from({ length: 100 }, () => e.crypto().randomUUID());
  for (const id of ids) assert(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(id), id);
  assert.equal(new Set(ids).size, 100);
});

test("an id made while the component is built is refused: every instance would have it", () => {
  assert.throws(() => engine().crypto().randomUUID(), /Call it in a handler/);
  assert.throws(() => engine().crypto().getRandomValues(new Uint8Array(4)), /Call it in a handler/);
});

test("an engine that has crypto keeps its own", () => {
  const own = {}, math = { random: () => 0.5 } as Math, scope = { crypto: own };
  install(scope, math)();
  assert.equal(scope.crypto, own);
  assert.equal(math.random(), 0.5);
});
