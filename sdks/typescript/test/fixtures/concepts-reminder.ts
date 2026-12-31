import { alarms, defineActor, storage } from "@wasmkeep/sdk";

// One actor for each reminder.
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS reminder (text TEXT, sent INTEGER DEFAULT 0)");
  },

  fetch(req) {
    storage.exec("INSERT INTO reminder (text) VALUES (?)", req.text());
    alarms.set(Date.now() + 60_000); // in one minute
    storage.flush(); // the row and the alarm are safe
    return "I will remind you\n";
  },

  alarm() {
    for (const row of storage.query("SELECT text FROM reminder WHERE sent = 0")) {
      console.log(`reminder: ${row.text}`); // here you would call an email API
    }
    storage.exec("UPDATE reminder SET sent = 1");
  },
});
