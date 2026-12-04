// The parts of bench/channelsload that need no server, tested in
// bench/test/channels-load.test.mjs.

/** Logarithmic buckets: bounded memory; percentile upper bounds within 1%
 * or 1 ms (as bench/room-group.mjs). */
export class Histogram {
  bins = new Map(); count = 0; max = 0;
  add(ms) { const b = Math.ceil(Math.log(Math.max(1, ms)) / Math.log(1.01)); this.bins.set(b, (this.bins.get(b) ?? 0) + 1); this.count++; if (ms > this.max) this.max = ms; }
  merge(other) { for (const [b, k] of other.bins) this.bins.set(b, (this.bins.get(b) ?? 0) + k); this.count += other.count; this.max = Math.max(this.max, other.max); }
  summary() {
    const entries = [...this.bins].sort((a, b) => a[0] - b[0]);
    const at = p => { let n = 0; const found = entries.find(([, k]) => (n += k) >= Math.ceil(this.count * p / 100)); return found ? Math.round(1.01 ** found[0] * 10) / 10 : null; };
    return { count: this.count, p50_ms: at(50), p99_ms: at(99), max_ms: this.count ? Math.round(this.max * 10) / 10 : null };
  }
}

/** Whether a channel left behind its room's head after phase `phase` is
 * exempt: a cha channel whose credit was held back, in the slow phase's
 * own check only. Its client's chb, and every phase after, count. */
export function slowedIn(phase, ch) {
  return phase === 'slow' && ch.group === 'cha' && ch.everSlow;
}

// Patterns are built from strings, so the repository's path check reads no
// regular expression as a file path.
const ROOM = new RegExp('^(cha|chb)-\\d{1,3}$'), PHASE = new RegExp('^[a-z][a-z0-9-]{0,23}$');

/** The room of a channel's path (`cha-3` for r/cha-3/join?...), or null. */
export function roomOf(path) {
  const parts = (path ?? '').split('/');
  return parts.length >= 4 && parts[0] === '' && parts[1] === 'r' && ROOM.test(parts[2]) ? parts[2] : null;
}

/** A body's tag: `wkbench:RUN:ROOM:SENT:` anywhere in it. */
export function tagOf(body) {
  const at = body.indexOf('wkbench:');
  if (at < 0) return null;
  const [, run, room, sent] = body.slice(at).split(':');
  const ms = Number(sent);
  return run && room && Number.isFinite(ms) ? { run, room, sent: ms } : null;
}

export function parsePhases(text) {
  const phases = text.split(',').map(part => {
    const [name, length, ...rest] = part.split(':');
    if (!PHASE.test(name ?? '') || rest.length) throw Error(`invalid phase ${part}`);
    if (length === 'signal') return { name, secs: null };
    const secs = Number(length);
    if (!Number.isFinite(secs) || secs <= 0) throw Error(`invalid phase ${part}`);
    return { name, secs };
  });
  if (new Set(phases.map(p => p.name)).size !== phases.length) throw Error('phase names repeat');
  return phases;
}

const MAX_BYTES = 4 * 1024 * 1024, MAX_MESSAGES = 256;

/** A WebSocket as the channel client sees it, which watches the channel
 * frames going by: it knows each channel number's path, reports `closed`,
 * `refused` and `going` frames, and holds back the client's `credit` for
 * the paths `owner.withhold(path)` names (the slow mode) until `release()`. */
export class GateSocket {
  onopen = null; onmessage = null; onclose = null; onerror = null;
  /** Channel number to path, while the channel is not gone. */
  paths = new Map();
  /** Channel number to credit held back: bytes and messages. */
  withheld = new Map();
  constructor(ws, owner) {
    this.ws = ws; this.owner = owner;
    ws.onopen = () => { this.owner.opened?.(this); this.onopen?.(); };
    ws.onmessage = e => { if (typeof e.data === 'string') this.observe(e.data); this.onmessage?.(e); };
    ws.onclose = e => { this.owner.socketClosed?.(this, e.code); this.onclose?.(e); };
    ws.onerror = () => this.onerror?.();
  }
  get protocol() { return this.ws.protocol; }
  get binaryType() { return this.ws.binaryType; }
  set binaryType(v) { this.ws.binaryType = v; }
  send(data) {
    if (typeof data === 'string') {
      const f = JSON.parse(data);
      if (f.t === 'sub') this.paths.set(f.c, f.p);
      else if (f.t === 'credit' && this.owner.withhold?.(this.paths.get(f.c))) {
        const w = this.withheld.get(f.c) ?? { n: 0, m: 0 };
        w.n += f.n ?? 0; w.m += f.m ?? 0;
        this.withheld.set(f.c, w);
        this.owner.held?.(this.paths.get(f.c));
        return;
      }
    }
    this.ws.send(data);
  }
  /** Sends what was held back, for the channels still there. The host caps
   * a window at 4 MiB and 256 messages, so one frame each is enough. */
  release() {
    for (const [c, w] of this.withheld) {
      if (!this.paths.has(c) || (!w.n && !w.m)) continue;
      const f = { t: 'credit', c };
      if (w.n) f.n = Math.min(w.n, MAX_BYTES);
      if (w.m) f.m = Math.min(w.m, MAX_MESSAGES);
      try { this.ws.send(JSON.stringify(f)); } catch { /* a socket going: its channels resubscribe */ }
    }
    this.withheld.clear();
  }
  close(code, reason) { this.ws.close(code, reason); }
  observe(text) {
    let f;
    try { f = JSON.parse(text); } catch { return; }
    if (f.t === 'closed' || f.t === 'refused') {
      const path = this.paths.get(f.c);
      this.paths.delete(f.c); this.withheld.delete(f.c);
      this.owner.control?.(f, path);
    } else if (f.t === 'going') this.owner.control?.(f, null);
  }
}

/** What the client gets when it would fall back to a plain socket: one
 * that closes at once, never reaching a server. A run measures channels
 * only; the channel client tries its channel socket again after it. */
export class NoPlainSocket {
  protocol = ''; binaryType = ''; onopen = null; onmessage = null; onclose = null; onerror = null;
  constructor() { setTimeout(() => this.onclose?.({ code: 1006, reason: '' }), 0); }
  send() {}
  close() {}
}

/** Rule 6 of the room's client protocol (ADR 0040), as the SDK's room
 * client applies it: a 429 or any 5xx is retried after `Retry-After` plus
 * full jitter, each request within 30 s; the page halves after a 5xx other
 * than 503. `url` may be a function, asked at each attempt; `get(url,
 * signal)` returns a fetch Response. */
export async function fetchHistory({ url, after, signal, get, state = { limit: 256 }, sleep = ms => new Promise(r => setTimeout(r, ms)), random = Math.random }) {
  for (let k = 0; ; k++) {
    signal?.throwIfAborted();
    const u = new URL(typeof url === 'function' ? url() : url);
    if (after) u.searchParams.set('after', `${after.e}.${after.n}`);
    if (state.limit < 256) u.searchParams.set('limit', String(state.limit));
    let response, page;
    const attempt = signal ? AbortSignal.any([signal, AbortSignal.timeout(30000)]) : AbortSignal.timeout(30000);
    try {
      response = await get(u.toString(), attempt);
      if (response.ok) page = await response.json();
    } catch (e) {
      signal?.throwIfAborted();
      response = { status: 599, headers: new Headers(), ok: false, error: e };
    }
    if (page) { state.limit = Math.min(256, state.limit * 2); return page; }
    if (response.status !== 429 && response.status < 500) throw Error(`history answered ${response.status}`);
    if (response.status >= 500 && response.status !== 503 && response.status !== 599) state.limit = Math.max(1, Math.floor(state.limit / 2));
    const retry = Number(response.headers?.get?.('retry-after') ?? 0);
    await sleep((Number.isFinite(retry) ? retry * 1000 : 0) + random() * Math.min(30000, 500 * 2 ** Math.min(k, 16)));
  }
}
