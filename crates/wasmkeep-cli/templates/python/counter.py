"""Class `counter`: each actor (`counter/alice`, `counter/bob`, ...) is a counter
of its own, in its own SQLite database, so it survives restarts.

- `GET /` answers the value
- `POST /` adds one and answers the new value
"""

from wasmkeep import Actor, Response, storage


class Counter(Actor):
    # Runs before an actor's first request, once for each version of the code.
    def init(self):
        storage.exec(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK (id = 1), value INTEGER NOT NULL)"
        )
        storage.exec("INSERT OR IGNORE INTO counter (id, value) VALUES (1, 0)")

    def fetch(self, req):
        if req.method == "POST":
            # Durable: the caller gets an answer only once the write is safe. With
            # `exec` the answer comes first, and what it said is lost if the node dies then.
            storage.exec_durable("UPDATE counter SET value = value + 1 WHERE id = 1")
        elif req.method != "GET":
            return Response("use GET or POST\n", 405)
        [row] = storage.query("SELECT value FROM counter WHERE id = 1")
        return f"{row['value']}\n"


# What the component exports: keep it at module level.
WitWorld, IncomingHandler = Counter.exports()
