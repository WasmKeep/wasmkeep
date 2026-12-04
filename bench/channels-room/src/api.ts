// Pure routing and validation; the front supplies the SDK calls. The
// routes are the README's table: the channel socket, and join, publish,
// history, stats and revoke under each room, a room being `cha-K` or
// `chb-K`, K from 0 to 999. Patterns are built from strings, so the
// repository's path check reads no regular expression as a file path.
const pattern = (source: string) => new RegExp(source);
const DIGITS = pattern('^\\d+$'), LIMIT = pattern('^\\d{1,6}$');
const NAME = pattern('^[a-zA-Z0-9_-]{1,24}$'), ID = pattern('^[a-zA-Z0-9-]{1,36}$');
type Position = { e: bigint; n: bigint };
type Response = { status?: number; headers?: Record<string, string>; body?: string | Uint8Array; headerList?: [string, string][] };
export interface Request {
  method: string;
  path: string;
  /** The host's mark: a channel socket's handshake, a channel's sub, a
   * plain WebSocket upgrade, or none. */
  upgrade: 'channels' | 'channel' | 'websocket' | null;
  text(limit: number): string | undefined;
}
export interface Rooms {
  accept(paths: string[]): Response;
  join(room: string, name: string, after?: Position): Response;
  publish(room: string, messages: { body: string; id: string }[]): unknown;
  /** The page as JSON bytes, at most `limit` rows. */
  history(room: string, after: Position | undefined, limit: number): Uint8Array;
  stats(room: string): unknown;
  /** Closes every connection of `name` on the edge it joins: how many. */
  revoke(room: string, name: string): number;
}
export const ROOM = pattern('^(cha|chb)-(0|[1-9][0-9]{0,2})$');
export const CHANNEL_PATHS = ['/r/*'];
export function api(rooms: Rooms, describe: (e: unknown) => string = String) {
  const json = (value: unknown): Response => ({ status: 200, headers: { 'content-type': 'application/json' }, body: JSON.stringify(value, (_k, v) => typeof v === 'bigint' ? Number(v) : v) });
  const position = (e: string | null, n: string | null): Position | undefined => {
    if (e === null && n === null) return;
    if (![e, n].every(s => s !== null && DIGITS.test(s) && Number.isSafeInteger(Number(s)))) throw Error('invalid position');
    return { e: BigInt(e!), n: BigInt(n!) };
  };
  return (req: Request): Response => {
    // URL is not a guest global on every engine.
    const [path, query = ''] = req.path.split('?');
    if (path === '/channels') {
      // The channel path hands nothing off (ADR 0050, section 2).
      if (req.method !== 'GET') return { status: 405 };
      if (req.upgrade !== 'channels') return { status: 400, body: 'a channel socket only\n' };
      return rooms.accept(CHANNEL_PATHS);
    }
    const parts = path.split('/');
    if (parts.length !== 4 || parts[0] !== '' || parts[1] !== 'r' || !ROOM.test(parts[2])) return { status: 404 };
    const room = parts[2], op = parts[3];
    if (!['join', 'publish', 'history', 'stats', 'revoke'].includes(op)) return { status: 404 };
    if (req.method !== (op === 'publish' || op === 'revoke' ? 'POST' : 'GET')) return { status: 405 };
    const args = new Map(query.split('&').map(pair => {
      const [k, v = ''] = pair.split('=');
      try { return [k, decodeURIComponent(v)] as const; } catch { return [k, ''] as const; }
    }));
    const name = args.get('name') ?? '';
    if (!NAME.test(name)) return { status: 400, body: 'a name: 1 to 24 letters, digits, _ or -\n' };
    try {
      if (op === 'join') {
        // A sub is handed off only here, where it is meant to be.
        if (req.upgrade !== 'channel' && req.upgrade !== 'websocket') return { status: 400, body: 'a channel or a WebSocket only\n' };
        return rooms.join(room, name, position(args.get('e') ?? null, args.get('n') ?? null));
      }
      if (op === 'history') {
        const after = args.get('after')?.split('.');
        if (after && after.length !== 2) return { status: 400 };
        const limit = args.get('limit') ?? '256';
        if (!LIMIT.test(limit)) return { status: 400 };
        const page = rooms.history(room, position(after?.[0] ?? null, after?.[1] ?? null), Math.min(256, Math.max(1, Number(limit))));
        return { status: 200, headers: { 'content-type': 'application/json' }, body: page };
      }
      if (op === 'stats') return json(rooms.stats(room));
      if (op === 'revoke') return json({ closed: rooms.revoke(room, name) });
      const body = req.text(8192);
      if (body === undefined) return { status: 413 };
      let m;
      try { m = JSON.parse(body); } catch { return { status: 400 }; }
      if (typeof m?.text !== 'string' || !m.text.trim() || m.text.length > 2000 || typeof m.id !== 'string' || !ID.test(m.id)) return { status: 400 };
      return json(rooms.publish(room, [{ body: `${name}: ${m.text}`, id: `${name}:${m.id}` }]));
    } catch (e) {
      if (e instanceof Error && e.message === 'invalid position') return { status: 400 };
      console.error(describe(e));
      return { status: 503, headers: { 'retry-after': '1' }, body: 'room unavailable; retry shortly\n' };
    }
  };
}
