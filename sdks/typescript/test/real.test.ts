// A real as the database client writes it (crates/wasmkeep-sdk/src/real-vectors.txt).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { valueFrom, wireValue } from "../src/db-wire";

test("digits read back as the same double", () => {
  const file = readFileSync("../../crates/wasmkeep-sdk/src/real-vectors.txt", "utf8");
  const lines = file.split("\n").filter((l) => l !== "" && !l.startsWith("#"));
  assert.equal(lines.length, 46);
  for (const line of lines) {
    const [bits, digits] = line.split("|");
    const v = new DataView(new BigUint64Array([BigInt(`0x${bits}`)]).buffer).getFloat64(0, true);
    assert.deepEqual(wireValue({ tag: "real", val: v }), { real: digits }, line);
    assert.deepEqual(wireValue({ tag: "real", val: -v }), { real: `-${digits}` }, line);
    assert.deepEqual(valueFrom({ real: digits }), { tag: "real", val: v }, line);
  }
});
