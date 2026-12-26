import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { Names, ShardError } from '../src/shard-state';
import { checkAsk, clearAsk, decodeAnswer, encodeAsk, noOperator, repairAsk, type Clear, type OperatorAnswer } from '../src/shard-operator';
import { Writer } from '../src/wire';
const bytes = (hex: string) => hex === '-' ? new Uint8Array() : Uint8Array.from(hex.match(/../g) ?? [], h => parseInt(h, 16));
const texts = (s: string) => s === '-' ? [] : s.split(';');
test('shared operator vectors: a call, and its answer', () => {
    let seen = 0;
    for (const line of readFileSync('../../crates/wasmkeep-sdk/src/shard/operator-vectors.txt', 'utf8').split('\n').filter(l => l && !l.startsWith('#'))) {
        const p = line.split('|'), last = p.at(-1)!;
        seen++;
        if (p[0] === 'answer') {
            const want: OperatorAnswer = {
                clean: p[1] === 'clean', lines: texts(p[2]).map(t => ({ blocks: t.startsWith('!'), text: t.replace(/^!/, '') })),
                advice: texts(p[3]), newer: texts(p[4]), accept: bytes(p[5]), again: bytes(p[6]), waits: texts(p[7]).join(''),
            };
            assert.deepEqual(decodeAnswer(bytes(last)), want, line);
            assert.throws(() => decodeAnswer(bytes(last).slice(0, last.length / 4)), ShardError, line);
            continue;
        }
        const f = p[1].split(','), names = new Names(f[0], f[1], f[2]), n = (i: number) => BigInt(f[i]);
        if (p[0] === 'missing') {
            assert.equal(noOperator(names), last);
            continue;
        }
        const how = (): Clear => { const [kind, rows, of] = f[6].split(' '); return kind === 'drop' ? { kind, rows: BigInt(rows), of } : { kind: 'reopen' }; };
        const more: Record<string, () => (w: Writer) => void> = {
            about: () => () => { }, check: () => checkAsk(f[3] === '-' ? undefined : n(3)),
            repair: () => repairAsk(n(3), bytes(f[4]), bytes(f[5])), 'clear-aside': () => clearAsk(n(3), n(4), n(5), how()),
        };
        assert.deepEqual(encodeAsk(names, more[p[0]]()), bytes(last), line);
    }
    assert.equal(seen, 14);
});
