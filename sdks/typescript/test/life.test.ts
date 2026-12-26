// The cases of the Rust SDK's `life` module (crates/wasmkeep-sdk/src/life.rs).
import { test } from "node:test";
import assert from "node:assert/strict";
import { fromStorage } from "../src/schema";
import { countsOn, init, putBack } from "../src/life";
import * as db from "./directory-storage-stub";

const A = "3f9a1c0e5b7d2a44.0", BACK = "3f9a1c0e5b7d2a44.1";

test("a counter that was put back is told by its incarnation", () => {
    for (const [stored, own, back] of [
        [undefined, A, false],
        [A, A, false],
        // Restored before this rule came, and since.
        [undefined, "3f9a1c0e5b7d2a44.2", true],
        [A, BACK, true],
        // The whole app put back: another scope, and its count begins anew.
        [A, "00000000000000aa.0", true],
    ] as const)
        assert.equal(putBack(stored, own), back, `${stored} ${own}`);
});
test("it is done once, and again if it was rolled back", () => {
    db.install(":memory:");
    const sql = fromStorage(db);
    init(sql);
    const asks = (pattern: string, own?: string) => {
        let raised: bigint | undefined;
        countsOn(sql, pattern, own, 5, clock => { raised = clock; });
        return raised;
    };
    assert.equal(asks("room"), undefined, "a node that does not say it");
    assert.equal(asks("room", A), undefined);
    db.exec("BEGIN", []);
    assert.equal(asks("room", BACK), 5000n);
    assert.equal(asks("room", BACK), undefined);
    db.exec("ROLLBACK", []);
    assert.equal(asks("room", BACK), 5000n);
    assert.equal(asks("room", BACK), undefined);
    assert.equal(asks("aggregate", BACK), 5000n, "its own row");
    db.close();
});
