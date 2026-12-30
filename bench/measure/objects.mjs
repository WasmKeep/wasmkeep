// The same SQLite Durable Objects on workerd and celld.
import { DurableObject } from "cloudflare:workers";

export class Ledger extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.probed = false;
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS ops (seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE)");
  }

  async fetch(request) {
    const url = new URL(request.url);
    const sql = this.ctx.storage.sql;
    if (request.method === "POST") {
      const id = url.searchParams.get("id");
      sql.exec(`INSERT INTO ops (seq, id) SELECT COALESCE(MAX(seq), 0) + 1, ?
                FROM ops WHERE true ON CONFLICT (id) DO UPDATE SET seq = seq`, id);
      const seq = sql.exec("SELECT seq FROM ops WHERE id = ?", id).one().seq;
      await this.ctx.storage.sync();
      return new Response(String(seq));
    }
    let prefix = "";
    if (url.pathname.split("/").at(-1) === "probe") {
      prefix = this.probed ? "warm\n" : "cold\n";
      this.probed = true;
    }
    const rows = sql.exec("SELECT seq, id FROM ops ORDER BY seq").toArray();
    return new Response(prefix + rows.map(r => `${r.seq} ${r.id}\n`).join(""));
  }
}

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS messages (seq INTEGER PRIMARY KEY, body TEXT NOT NULL)");
  }

  fetch(request) {
    if (request.headers.get("Upgrade")?.toLowerCase() === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    const rows = this.ctx.storage.sql.exec("SELECT seq, body FROM messages ORDER BY seq").toArray();
    return new Response(rows.map(r => `${r.seq} ${r.body}\n`).join(""));
  }

  async webSocketMessage(_, body) {
    const row = this.ctx.storage.sql.exec(
      "INSERT INTO messages (body) VALUES (?) RETURNING seq", body).one();
    await this.ctx.storage.sync();
    for (const socket of this.ctx.getWebSockets()) socket.send(`${row.seq} ${body}`);
  }
}

export default {
  fetch(request, env) {
    const [, , kind, name] = new URL(request.url).pathname.split("/");
    const binding = kind === "room" ? env.ROOM : env.LEDGER;
    return binding.get(binding.idFromName(name)).fetch(request);
  }
};
