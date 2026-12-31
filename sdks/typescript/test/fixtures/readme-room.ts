import { defineActor, sockets, storage } from "@wasmkeep/sdk";

// One actor for each room, each with its own SQLite database.
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, text TEXT)");
  },

  websocket: {
    // Someone joins: show the last 20 messages.
    open(conn) {
      const last = storage.query("SELECT text FROM messages ORDER BY id DESC LIMIT 20");
      for (const row of last.reverse()) sockets.send(conn, String(row.text));
    },

    // Someone speaks: save it, then show it to everyone in the room.
    message(_conn, text) {
      if (typeof text !== "string") return;
      storage.exec("INSERT INTO messages (text) VALUES (?)", text);
      sockets.broadcast(text);
    },
  },
});
