// A counter actor in Goose, with the WasmKeep Goose SDK (sdks/goose). GET
// returns the value, POST increments it; each actor name is its own counter,
// kept in its SQLite database. A growing array holds up to 4 MB: GOOSE_STACK,
// in sdks/goose/README.md, says how to change it.
import wasmkeep;

export fn actor_init() {
    wasmkeep::exec("CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK (id = 1), value INTEGER NOT NULL)");
    wasmkeep::exec("INSERT OR IGNORE INTO counter (id, value) VALUES (1, 0)");
}

export fn actor_fetch() {
    let method = wasmkeep::method();
    if method == "POST" {
        // Durable: the caller gets an answer only once the write is safe.
        wasmkeep::exec_durable("UPDATE counter SET value = value + 1 WHERE id = 1");
    } else if method != "GET" {
        wasmkeep::reply(405, "use GET or POST\n");
        return;
    }
    wasmkeep::reply(200, str(wasmkeep::query_int("SELECT value FROM counter WHERE id = 1"), "\n"));
}
