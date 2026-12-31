import { defineActor, storage } from "@wasmkeep/sdk";

// One actor for each show. It sells each seat once.
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS seats (seat TEXT PRIMARY KEY, who TEXT)");
  },

  fetch(req) {
    const { seat, who } = req.json() as { seat: string; who: string };
    // Nothing else runs in this actor between the check and the write.
    const [taken] = storage.query("SELECT who FROM seats WHERE seat = ?", seat);
    if (taken && taken.who !== who) return { status: 409, body: "taken\n" };
    storage.execDurable("INSERT OR IGNORE INTO seats (seat, who) VALUES (?, ?)", seat, who);
    return "yours\n";
  },
});
