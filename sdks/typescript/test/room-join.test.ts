import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Client, join } from '../src/broadcast-client';
import { Writer } from '../src/wire';
import { install } from './host-stub';
test('join batches lookup and the pusher poke, ignores poke failure, retries missing map once', () => {
    const requests: string[] = [];
    let lookups = 0;
    install((a, r) => {
        requests.push(a + r.path);
        if (a === 'pusher/r')
            return { status: 503, headers: [], body: new Uint8Array() };
        if (!lookups++)
            return { status: 404, headers: [], body: new Uint8Array() };
        return { status: 200, headers: [], body: new Writer().u64(1).u64(0).u64(0).u64(0).bytes(new TextEncoder().encode('edge/r.e1')).u64(1).bytes(new Uint8Array()).finish() };
    });
    const r = new Client('room/r').join('directory/bg:r', 'client&x', { e: 1n, n: 7n });
    assert(typeof r === 'object' && !(r instanceof Uint8Array));
    assert.equal(r.status, 426);
    assert.equal(requests.length, 3);
    assert.equal(requests[1], 'pusher/r/wasmkeep-pusher/v1/poke');
    assert(JSON.stringify(r).includes('&e=1&n=7'));
    assert(JSON.stringify(r).includes('client%26x'));
    assert.throws(() => (join as unknown as () => void)(), /room\.join went in 0\.22: write `new room\.Client\(room\)\.join\(/);
});
test('a publish pokes the pusher when the room asks for it, up to three times, and fails with none', () => {
    let pokes = 0, asks = 1, answers: number[] = [];
    install((a, r) => {
        if (a === 'pusher/r') {
            pokes++;
            assert.equal(r.path, '/wasmkeep-pusher/v1/poke');
            assert.deepEqual(r.body, new Writer().u64(1).finish());
            return { status: answers.shift() ?? 200, headers: [], body: new Uint8Array() };
        }
        return { status: 200, headers: [], body: new Writer().u64(1).u64(1).u64(7).u64(asks).finish() };
    });
    const publish = (...said: number[]) => { pokes = 0; answers = said; assert.deepEqual(new Client('room/r').publish([{ body: 'x' }]), [{ e: 1n, n: 7n }]); return pokes; };
    assert.equal(publish(), 1);
    assert.equal(publish(503), 2);
    assert.equal(publish(503, 503, 503), 3);
    asks = 0;
    assert.equal(publish(), 0);
});
