import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { SIZE_SQL } from '../src/kv-mapped';
import { SHARD_KV } from '../src/forms';

// The size the policy reads every interval scans the table, never a lookup
// per row through the (point, key) index, and answers as the indexed form.
// On node's SQLite; the Rust SDK checks the same shape on the host's.
const be = (n: bigint) => { const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, n); return b; };
function db(): DatabaseSync {
    const d = new DatabaseSync(':memory:');
    d.exec(SHARD_KV.tables[0].ddl);
    d.exec('CREATE INDEX wasmkeep_shard_kv_point ON wasmkeep_shard_kv (point, key)');
    const put = d.prepare('INSERT INTO wasmkeep_shard_kv (key, point, value, version) VALUES (?, ?, ?, 1)');
    for (let n = 0n; n < 400n; n++)
        put.run(new TextEncoder().encode(`key${n}`), be((n * 0x0123_4567_89ab_cdefn) & 0xffff_ffff_ffff_ffffn), new Uint8Array(5000 + Number(n % 7n) * 100));
    return d;
}
const indexed = SIZE_SQL.replace(' NOT INDEXED', '').replaceAll('+point', 'point');
const plan = (d: DatabaseSync, sql: string) =>
    d.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(be(0n), be(1n << 62n)).map((r) => String((r as { detail: string }).detail));

test('the size scans the table without an index lookup', () => {
    const d = db();
    const p = plan(d, SIZE_SQL);
    assert(p.some((l) => l.startsWith('SCAN wasmkeep_shard_kv')), p.join('; '));
    assert(!p.some((l) => l.includes('INDEX')), p.join('; '));
    assert(plan(d, indexed).some((l) => l.includes('INDEX')));
});

test('the scan answers as the indexed form on bounded and open ranges', () => {
    const d = db();
    let nonzero = 0;
    const ranges: [bigint, bigint | null][] = [[0n, null], [0n, 1n << 63n], [1n << 63n, null], [0x1234_5678_0000_0000n, 0x9abc_def0_0000_0000n], [2n ** 64n - 6n, null], [5n, 6n]];
    for (const [lo, hi] of ranges) {
        const one = (sql: string) => Object.values(d.prepare(sql).all(be(lo), hi === null ? null : be(hi))[0]);
        const a = one(SIZE_SQL);
        assert.deepEqual(a, one(indexed));
        if (Number(a[0]) > 0) nonzero++;
    }
    assert(nonzero >= 3);
});
