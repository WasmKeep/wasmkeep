// UTF-8 `TextEncoder` and `TextDecoder` for engines that lack them.
//
// StarlingMonkey (`wasmkeep-ts build --engine starlingmonkey`) provides
// both; QuickJS (the default engine) provides neither. When they are
// missing, this module installs UTF-8-only versions on `globalThis`, so
// the SDK and actor code use the same names on either engine. Other
// encodings and `decode(..., { stream: true })` are not supported.

// What QuickJS does natively, measured in the engine on 3.6 KB of JSON: a
// loop over the text in JavaScript costs 140 ns per character, its own
// base64 (`btoa`, `Uint8Array.fromBase64`) 3, a regular expression's
// character class 9, `encodeURIComponent` 20. So the bytes of a text are
// made by the engine: ASCII is its own "binary string" (one character per
// byte), any other text becomes one through `encodeURIComponent`, and
// base64 there and back turns a binary string into bytes. Decoding goes the
// same way back. An engine without these (none that the SDK builds for)
// takes the loops below, which the tests hold to the same answers.
type Engine = {
  btoa(s: string): string;
  atob(s: string): string;
  fromBase64(s: string): Uint8Array;
  toBase64(this: Uint8Array): string;
};
// Taken once, here: an app may put a `btoa` of its own in place, often one
// that makes its text UTF-8 first, and no answer may pass through that.
const engine: Partial<Engine> = {
  btoa: (globalThis as Partial<Engine>).btoa,
  atob: (globalThis as Partial<Engine>).atob,
  fromBase64: (Uint8Array as Partial<Engine>).fromBase64,
  toBase64: (Uint8Array.prototype as Partial<Engine>).toBase64,
};
const { btoa, atob, fromBase64, toBase64 } = engine as Engine;
const toWellFormed = (String.prototype as { toWellFormed?: (this: string) => string }).toWellFormed;

/** Whether `f` gives `true`: what an engine lacks throws. */
function works(f: () => boolean): boolean {
  try {
    return f();
  } catch {
    return false;
  }
}

/** Whether the engine has what encoding and decoding by it need, tried on a
 * byte past ASCII: it may have been replaced before this ran. Tests turn
 * these off to run the loops. */
export const byEngine = {
  encode: works(() => {
    const b = fromBase64(btoa("a\xff"));
    return b.length === 2 && b[1] === 0xff && toWellFormed!.call("\ud800") === "\ufffd";
  }),
  decode: works(() => atob(toBase64.call(new Uint8Array([0x61, 0xff]))) === "a\xff"),
};

/** `s` as the host takes text: a lone surrogate (half an emoji, where a text
 * was cut) is U+FFFD, as the web's own APIs make it. QuickJS's binding stops
 * the actor at one; the other engine's does this itself. */
export function hostText(s: string): string {
  return toWellFormed === undefined ? s : toWellFormed.call(s);
}

/** At most this much of a text goes through the engine at once (a multiple
 * of 3, so base64 pieces join without padding): a larger one would hold a
 * base64 copy of itself, a third larger again, while it is converted, and
 * a regular expression would run over all of it in one match. */
const PIECE = 3 << 16;

/** Whether `s` is ASCII only. A long text is matched from its start, which
 * stops at the first other character instead of looking for one from every
 * position; a short one (a header's value) is looked through, which costs
 * less to start. */
const asciiRun = /[\x00-\x7f]*/y;
const nonAscii = /[^\x00-\x7f]/;
function isAscii(s: string): boolean {
  if (s.length < 48) return !nonAscii.test(s);
  for (let at = 0; at < s.length; at += PIECE) {
    const part = s.length <= PIECE ? s : s.slice(at, at + PIECE);
    asciiRun.lastIndex = 0;
    asciiRun.test(part);
    if (asciiRun.lastIndex !== part.length) return false;
  }
  return true;
}

/** A binary string (every character below 256) as bytes. */
function binaryToBytes(bin: string): Uint8Array {
  if (bin.length <= PIECE) return fromBase64(btoa(bin));
  const out = new Uint8Array(bin.length);
  for (let at = 0; at < bin.length; at += PIECE) out.set(fromBase64(btoa(bin.slice(at, at + PIECE))), at);
  return out;
}

/** Bytes as a binary string. */
function bytesToBinary(b: Uint8Array): string {
  if (b.length <= PIECE) return atob(toBase64.call(b));
  const pieces: string[] = [];
  for (let at = 0; at < b.length; at += PIECE) pieces.push(atob(toBase64.call(b.subarray(at, at + PIECE))));
  return pieces.join("");
}

/** `input` as UTF-8, by the engine (see above). A lone surrogate is U+FFFD,
 * as `toWellFormed` makes it. */
function encodeNative(input: string): Uint8Array {
  if (isAscii(input)) return binaryToBytes(input);
  return binaryToBytes(unescape(encodeURIComponent(toWellFormed!.call(input))));
}

/** `input` as UTF-8, one character at a time. */
function encodeLoop(input: string): Uint8Array {
  // Fast paths, for the interpreter's sake (about 4x): ASCII copies code
  // units; other well-formed text is turned into one byte per unit by
  // the engine's own `encodeURIComponent` (which refuses lone
  // surrogates: those take the general path, as U+FFFD).
  if (input.length >= 64) {
    let bin: string | undefined = input;
    if (/[^\x00-\x7f]/.test(input)) {
      try {
        bin = unescape(encodeURIComponent(input));
      } catch {
        bin = undefined;
      }
    }
    if (bin !== undefined) {
      const out = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
      return out;
    }
  }
  // At most 3 bytes per UTF-16 code unit (a surrogate pair is 2 units, 4 bytes).
  const out = new Uint8Array(input.length * 3);
  let n = 0;
  for (let i = 0; i < input.length; i++) {
    let c = input.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdfff) {
      const d = c <= 0xdbff && i + 1 < input.length ? input.charCodeAt(i + 1) : 0;
      if (d >= 0xdc00 && d <= 0xdfff) {
        c = 0x10000 + ((c - 0xd800) << 10) + (d - 0xdc00);
        i++;
      } else {
        c = 0xfffd; // a lone surrogate
      }
    }
    if (c < 0x80) {
      out[n++] = c;
    } else if (c < 0x800) {
      out[n++] = 0xc0 | (c >> 6);
      out[n++] = 0x80 | (c & 0x3f);
    } else if (c < 0x10000) {
      out[n++] = 0xe0 | (c >> 12);
      out[n++] = 0x80 | ((c >> 6) & 0x3f);
      out[n++] = 0x80 | (c & 0x3f);
    } else {
      out[n++] = 0xf0 | (c >> 18);
      out[n++] = 0x80 | ((c >> 12) & 0x3f);
      out[n++] = 0x80 | ((c >> 6) & 0x3f);
      out[n++] = 0x80 | (c & 0x3f);
    }
  }
  return out.slice(0, n);
}

class Utf8Encoder {
  readonly encoding = "utf-8";

  encode(input = ""): Uint8Array {
    return byEngine.encode && typeof input === "string" ? encodeNative(input) : encodeLoop(input);
  }
}

class Utf8Decoder {
  readonly encoding = "utf-8";
  readonly fatal: boolean;
  readonly ignoreBOM: boolean;

  constructor(label = "utf-8", options: { fatal?: boolean; ignoreBOM?: boolean } = {}) {
    const l = String(label).trim().toLowerCase();
    if (l !== "utf-8" && l !== "utf8" && l !== "unicode-1-1-utf-8") {
      throw new RangeError(`unsupported encoding ${label}: only utf-8 is available`);
    }
    this.fatal = options.fatal === true;
    this.ignoreBOM = options.ignoreBOM === true;
  }

  // The WHATWG UTF-8 decoder: each maximal invalid sequence becomes one
  // U+FFFD, or a TypeError when `fatal`.
  decode(input?: ArrayBuffer | ArrayBufferView): string {
    const b =
      input === undefined
        ? new Uint8Array()
        : input instanceof Uint8Array
          ? input
          : input instanceof ArrayBuffer
            ? new Uint8Array(input)
            : new Uint8Array(input.buffer, input.byteOffset, input.byteLength);
    let i = !this.ignoreBOM && b[0] === 0xef && b[1] === 0xbb && b[2] === 0xbf ? 3 : 0;
    if (byEngine.decode) {
      // By the engine (see above): the bytes as a binary string, which is
      // the text when it is ASCII, and else goes through the engine's own
      // UTF-8 decoding, which throws on any invalid sequence; those take
      // the general path below.
      const bin = bytesToBinary(i === 0 ? b : b.subarray(i));
      if (isAscii(bin)) return bin;
      try {
        return decodeURIComponent(escape(bin));
      } catch {
        // invalid UTF-8: the WHATWG decoder below decides.
      }
    } else if (b.length - i >= 64) {
      // Without the engine's base64, for long inputs (about 8x on ASCII,
      // 2.5x otherwise): bytes to a binary string in pieces, then as above.
      let bin = "";
      for (let at = i; at < b.length; at += 8192) bin += String.fromCharCode.apply(null, b.subarray(at, Math.min(at + 8192, b.length)) as unknown as number[]);
      if (!/[\x80-\xff]/.test(bin)) return bin;
      try {
        return decodeURIComponent(escape(bin));
      } catch {
        // invalid UTF-8: the WHATWG decoder below decides.
      }
    }
    let s = "";
    const codes: number[] = [];
    const flush = () => {
      s += String.fromCodePoint(...codes);
      codes.length = 0;
    };
    while (i < b.length) {
      const x = b[i];
      let cp = x;
      let need = 0;
      let lower = 0x80;
      let upper = 0xbf;
      if (x < 0x80) {
        i++;
      } else {
        if (x >= 0xc2 && x <= 0xdf) {
          need = 1;
          cp = x & 0x1f;
        } else if (x >= 0xe0 && x <= 0xef) {
          need = 2;
          cp = x & 0x0f;
          if (x === 0xe0) lower = 0xa0;
          if (x === 0xed) upper = 0x9f;
        } else if (x >= 0xf0 && x <= 0xf4) {
          need = 3;
          cp = x & 0x07;
          if (x === 0xf0) lower = 0x90;
          if (x === 0xf4) upper = 0x8f;
        }
        let j = 1;
        if (need > 0) {
          for (; j <= need; j++) {
            const y = b[i + j];
            if (y === undefined || y < lower || y > upper) break;
            lower = 0x80;
            upper = 0xbf;
            cp = (cp << 6) | (y & 0x3f);
          }
        }
        if (need === 0 || j <= need) {
          if (this.fatal) throw new TypeError("The encoded data was not valid utf-8");
          cp = 0xfffd;
          i += need === 0 ? 1 : j; // the bad byte starts the next sequence
        } else {
          i += need + 1;
        }
      }
      codes.push(cp);
      if (codes.length >= 4096) flush();
    }
    flush();
    return s;
  }
}

const g = globalThis as Record<string, unknown>;
if (typeof g.TextEncoder !== "function") g.TextEncoder = Utf8Encoder;
if (typeof g.TextDecoder !== "function") g.TextDecoder = Utf8Decoder;

export { Utf8Decoder, Utf8Encoder };
