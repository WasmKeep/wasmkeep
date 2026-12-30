// HTTP clients call the engine gateway directly. Only the room needs a bridge.
import { createServer } from "node:http";
import { actor, setup } from "rivetkit";
import { createClient } from "rivetkit/client";
import { db } from "rivetkit/db";
import { WebSocketServer } from "ws";

const options = { sleepTimeout: Number(process.env.SLEEP_MS) };

function storage(schema) {
  return db({ onMigrate: async database => { await database.execute(schema); } });
}

async function lines(c, query) {
  const rows = await c.db.execute(query);
  return rows.map(row => `${row.seq} ${row.body}\n`).join("");
}

const ledger = actor({
  options,
  db: storage("CREATE TABLE IF NOT EXISTS ops (seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE)"),
  createVars: () => ({ probed: false }),
  actions: {
    async increment(c, id) {
      await c.db.execute(`INSERT INTO ops (seq, id) SELECT COALESCE(MAX(seq), 0) + 1, ?
                          FROM ops WHERE true ON CONFLICT (id) DO UPDATE SET seq = seq`, id);
      const [row] = await c.db.execute("SELECT seq FROM ops WHERE id = ?", id);
      return row.seq;
    },
    async read(c, probe) {
      const prefix = probe ? (c.vars.probed ? "warm\n" : "cold\n") : "";
      if (probe) c.vars.probed = true;
      return prefix + await lines(c, "SELECT seq, id AS body FROM ops ORDER BY seq");
    }
  }
});

const room = actor({
  options,
  db: storage("CREATE TABLE IF NOT EXISTS messages (seq INTEGER PRIMARY KEY, body TEXT NOT NULL)"),
  actions: {
    async publish(c, body) {
      const [row] = await c.db.execute("INSERT INTO messages (body) VALUES (?) RETURNING seq", body);
      c.broadcast("message", `${row.seq} ${body}`);
    },
    read(c) { return lines(c, "SELECT seq, body FROM messages ORDER BY seq"); },
    subscribed() { return true; }
  }
});

const registry = setup({ use: { ledger, room } });
registry.start();

if (process.env.PORT) {
  const client = createClient();
  const sockets = new WebSocketServer({ noServer: true, perMessageDeflate: false });
  const server = createServer(async (req, res) => {
    try {
      const name = req.url.split("/")[3];
      res.end(await client.room.getOrCreate([name]).read());
    } catch {
      res.writeHead(500).end();
    }
  });
  server.on("upgrade", async (req, socket, head) => {
    let connection;
    try {
      const name = req.url.split("/")[3];
      connection = client.room.getOrCreate([name]).connect();
      socket.once("close", () => connection.dispose());
      await connection.ready;
      let peer;
      connection.on("message", text => peer?.send(text));
      // The action follows the subscription on this same connection.
      await connection.subscribed();
      sockets.handleUpgrade(req, socket, head, ws => {
        peer = ws;
        ws.on("message", data => {
          connection.publish(data.toString()).catch(() => ws.close(1011));
        });
        ws.on("error", () => ws.terminate());
      });
    } catch {
      socket.destroy();
    }
  });
  server.listen(Number(process.env.PORT), "127.0.0.1");
}
