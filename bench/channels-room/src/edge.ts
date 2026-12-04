import { broadcast, caller, sockets, storage, type ActorDefinition } from '@wasmkeep/sdk';
// The SDK's edge, plus one route of the bench's own: `POST /bench/revoke`
// from the front closes every connection of one user (the `c` of the join
// path) with 4403, as an app revokes a grant (ADR 0050, section 3). The
// connections' users are kept in a table, so a woken edge still knows them.
export const REVOKED = 4403;
const edge = broadcast.defineEdge();
const user = (path: string): string | null => {
  for (const pair of (path.split('?')[1] ?? '').split('&')) {
    const at = pair.indexOf('=');
    if (at >= 0 && pair.slice(0, at) === 'c') return pair.slice(at + 1);
  }
  return null;
};
const definition: ActorDefinition = {
  init() {
    edge.init?.();
    storage.exec('CREATE TABLE IF NOT EXISTS bench_users(conn TEXT PRIMARY KEY, user TEXT NOT NULL)');
  },
  fetch(req) {
    if (req.path !== '/bench/revoke') return edge.fetch!(req);
    if (caller(req).kind !== 'front') return { status: 403 };
    if (req.method !== 'POST') return { status: 405 };
    const who = req.text(64);
    if (!who) return { status: 400 };
    const open = new Set(sockets.connections().map(String));
    let closed = 0;
    for (const row of storage.query('SELECT conn FROM bench_users WHERE user=?1', who)) {
      const conn = String(row.conn);
      if (open.has(conn)) { sockets.close(BigInt(conn), REVOKED, 'revoked'); closed++; }
    }
    storage.exec('DELETE FROM bench_users WHERE user=?1', who);
    return { status: 200, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ closed }) };
  },
  alarm: edge.alarm,
  websocket: {
    open(conn, path) {
      const accepted = edge.websocket!.open!(conn, path);
      const who = user(path);
      if (accepted !== false && who) {
        // Connection ids are not reused while the edge lives; a stale row
        // (an edge that moved) is skipped by the open-connection check.
        storage.exec('INSERT OR REPLACE INTO bench_users(conn, user) VALUES(?1, ?2)', String(conn), decodeURIComponent(who));
      }
      return accepted;
    },
    message: edge.websocket!.message,
    close(conn, code, reason) {
      storage.exec('DELETE FROM bench_users WHERE conn=?1', String(conn));
      edge.websocket!.close?.(conn, code, reason);
    },
  },
};
export default definition;
