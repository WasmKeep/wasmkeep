// QuickJS's TextEncoder/TextDecoder (src/text.ts) against node's native
// ones, short inputs and long ones, by the engine's own base64 and
// `encodeURIComponent` (as QuickJS runs them) and by the loops (an engine
// without those).
import { test } from "node:test";
import assert from "node:assert/strict";
import { byEngine, Utf8Decoder, Utf8Encoder } from "../src/text";
const long = (s: string) => (s ? s.repeat(Math.ceil(200 / s.length)) : s);
const texts = ["", "x", "é漢😀", "﻿bom", "a\ud800b", "\udc00", "\ud83d"].flatMap(s => [s, long(s), long("x") + s, s + long("é")]);
test("the polyfill encodes as TextEncoder does", () => {
    for (const s of texts)
        assert.deepEqual(new Utf8Encoder().encode(s), new TextEncoder().encode(s), JSON.stringify(s));
});
test("the polyfill decodes as TextDecoder does, fatal or not, BOM or not", () => {
    const bad = [[0xff], [0xc3, 0x28], [0xe2, 0x82], [0xed, 0xa0, 0x80], [0xc0, 0xaf], [0xf4, 0x90, 0x80, 0x80], [0xf0, 0x9f, 0x98]];
    const inputs = texts.map(s => new TextEncoder().encode(s)).concat(bad.flatMap(b => {
        const pad = new TextEncoder().encode(long("é"));
        return [Uint8Array.from(b), Uint8Array.from([...pad, ...b]), Uint8Array.from([...b, ...pad]), Uint8Array.from([0xef, 0xbb, 0xbf, ...pad, ...b, ...pad])];
    }));
    for (const b of inputs)
        for (const fatal of [false, true])
            for (const ignoreBOM of [false, true]) {
                let want: string | Error, got: string | Error;
                try { want = new TextDecoder("utf-8", { fatal, ignoreBOM }).decode(b); } catch (e) { want = e as Error; }
                try { got = new Utf8Decoder("utf-8", { fatal, ignoreBOM }).decode(b); } catch (e) { got = e as Error; }
                if (want instanceof Error)
                    assert(got instanceof TypeError, `${[...b]} fatal=${fatal}`);
                else
                    assert.equal(got, want, `${[...b]} fatal=${fatal} ignoreBOM=${ignoreBOM}`);
            }
});

/** `f` by the engine and by the loops. */
function bothWays(f: (how: string) => void): void {
    const was = { ...byEngine };
    try {
        assert(was.encode && was.decode, "this node has what the engine's way needs");
        f("by the engine");
        byEngine.encode = byEngine.decode = false;
        f("by the loops");
    } finally {
        Object.assign(byEngine, was);
    }
}

// A generator of its own, so a failure names a seed that gives it again.
function random(seed: number): () => number {
    let a = seed >>> 0;
    return () => {
        a = (a + 0x6d2b79f5) >>> 0;
        let t = Math.imul(a ^ (a >>> 15), 1 | a);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

test("both ways encode every kind of text as TextEncoder does", () => {
    bothWays((how) => {
        for (const s of texts) assert.deepEqual(new Utf8Encoder().encode(s), new TextEncoder().encode(s), `${how}: ${JSON.stringify(s)}`);
        // Latin-1 alone (one byte a character in the engine, two in UTF-8), the
        // characters that `encodeURIComponent` and `unescape` treat specially,
        // and every boundary of the encoding.
        for (const s of ["\x7f", "\x80", "\xff", "caf\xe9 \xe0 la cr\xe8me", "%41 %u0041 %zz 100% +", "\0", "a\0b", "\u07ff\u0800\uffff", "\ud7ff\ue000", "\u{10000}\u{10ffff}", "\ud83d\ude00\ud83d", "\udc00\ud800", "\ufeff\ufffe\ufffd"])
            for (const t of [s, long(s), long("x") + s + long("y")])
                assert.deepEqual(new Utf8Encoder().encode(t), new TextEncoder().encode(t), `${how}: ${JSON.stringify(t)}`);
        assert.deepEqual(new Utf8Encoder().encode(), new Uint8Array(), how);
    });
});

test("both ways convert a text larger than one piece, whatever is at the joins", () => {
    bothWays((how) => {
        // Past 3 << 16 characters the engine's way works in pieces.
        for (const unit of ["x", "\xe9", "\u6f22", "\ud83d\ude00", "a\ud800"]) {
            const s = "ab" + unit.repeat(Math.ceil(450_000 / unit.length));
            const want = new TextEncoder().encode(s);
            const got = new Utf8Encoder().encode(s);
            assert.equal(got.length, want.length, `${how}: ${JSON.stringify(unit)}`);
            let differs = -1;
            for (let i = 0; i < want.length && differs < 0; i++) if (got[i] !== want[i]) differs = i;
            assert.equal(differs, -1, `${how}: ${JSON.stringify(unit)} differs at byte ${differs}`);
            assert.equal(new Utf8Decoder().decode(want), new TextDecoder().decode(want), `${how}: ${JSON.stringify(unit)}`);
        }
    });
});

test("both ways agree with node on random text and random bytes", () => {
    bothWays((how) => {
        for (let seed = 1; seed <= 300; seed++) {
            const next = random(seed);
            const length = Math.floor(next() * (seed % 3 === 0 ? 300 : 40));
            // Code units from ranges that meet every branch: ASCII, Latin-1,
            // two and three bytes, and surrogates in any order.
            let s = "";
            for (let i = 0; i < length; i++) {
                const kind = Math.floor(next() * 6);
                const [from, to] = [[0, 0x80], [0x80, 0x100], [0x100, 0x800], [0x800, 0xd800], [0xd800, 0xe000], [0xe000, 0x10000]][kind];
                s += String.fromCharCode(from + Math.floor(next() * (to - from)));
            }
            assert.deepEqual(new Utf8Encoder().encode(s), new TextEncoder().encode(s), `${how}: seed ${seed}`);
            const bytes = new Uint8Array(length);
            for (let i = 0; i < length; i++) bytes[i] = next() < 0.6 ? Math.floor(next() * 0x80) : 0x80 + Math.floor(next() * 0x80);
            for (const b of [bytes, new TextEncoder().encode(s)])
                for (const fatal of [false, true]) {
                    let want: string | Error, got: string | Error;
                    try { want = new TextDecoder("utf-8", { fatal }).decode(b); } catch (e) { want = e as Error; }
                    try { got = new Utf8Decoder("utf-8", { fatal }).decode(b); } catch (e) { got = e as Error; }
                    if (want instanceof Error) assert(got instanceof TypeError, `${how}: seed ${seed} fatal`);
                    else assert.equal(got, want, `${how}: seed ${seed} fatal=${fatal}`);
                }
        }
    });
});

test("both ways decode a view into a larger buffer, a buffer, and nothing", () => {
    bothWays((how) => {
        const whole = new TextEncoder().encode("xx" + long("h\xe9llo ") + "yy");
        const part = whole.subarray(2, whole.length - 2);
        assert.equal(new Utf8Decoder().decode(part), long("h\xe9llo "), how);
        assert.equal(new Utf8Decoder().decode(new DataView(whole.buffer, 2, 5)), "h\xe9ll", how);
        assert.equal(new Utf8Decoder().decode(new Uint16Array([0x6968, 0x2021])), "hi! ", how);
        assert.equal(new Utf8Decoder().decode(whole.buffer.slice(0, 2) as ArrayBuffer), "xx", how);
        assert.equal(new Utf8Decoder().decode(), "", how);
        assert.equal(new Utf8Decoder().decode(new Uint8Array()), "", how);
    });
});

test("the existing cases hold by the loops too", () => {
    bothWays((how) => {
        for (const s of texts) {
            const b = new TextEncoder().encode(s);
            for (const ignoreBOM of [false, true])
                assert.equal(new Utf8Decoder("utf-8", { ignoreBOM }).decode(b), new TextDecoder("utf-8", { ignoreBOM }).decode(b), `${how}: ${JSON.stringify(s)}`);
        }
    });
});
