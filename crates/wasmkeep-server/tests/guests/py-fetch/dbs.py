"""`/db/...`: the routes of the app in examples/db/app, whose answers every
SDK's client of a database gives alike (crates/wasmkeep-server/tests/db_langs.rs
asks)."""

from wasmkeep import Response, db

# The schema: that of examples/db, which db.wasm takes from its client.
MAIN = db.Client(
    "db/main",
    migrations=[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
        "CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
        "CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
    ],
)
PUT = "INSERT OR REPLACE INTO vals (k, v) VALUES (?1, ?2)"
NOTE = "INSERT INTO notes (body) VALUES (?1)"


def show(v):
    if v is None:
        return "null"
    if isinstance(v, float):
        return f"{v:g}"
    return v.encode().hex() if isinstance(v, str) else v.hex() if isinstance(v, bytes) else str(v)


def note(text):
    [rows] = MAIN.batch([db.query_stmt(NOTE + " RETURNING id", [text])])
    return f"{rows.rows[0][0]}\n"


def count(table):
    return f"{MAIN.query(f'SELECT COUNT(*) AS n FROM {table}').objects()[0]['n']}\n"


def kept(*statements):
    MAIN.batch([db.exec_stmt(s) for s in statements])
    return "kept\n"


def types():
    values = [2**63 - 1, -(2**63), 2.0, 0.1, 'tab\t"é" \U0001f600\x01', b"\x00\xff\x10", None, b""]
    keys = ["a-max", "b-min", "c-real", "d-tenth", "e-text", "f-blob", "g-null", "h-empty"]
    MAIN.batch([db.exec_stmt(PUT, pair) for pair in zip(keys, values)])
    rows = MAIN.query("SELECT k, typeof(v) AS t, v FROM vals ORDER BY k")
    return "".join(f"{k} {t} {show(v)}\n" for k, t, v in rows)


BIG = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT zeroblob(20000) AS b FROM n"
ROUTES = {
    "POST notes": note,
    "GET notes": lambda _: "".join(f"{i} {b}\n" for i, b in MAIN.query("SELECT id, body FROM notes ORDER BY id")),
    "GET count": lambda _: count("notes"),
    "POST notes/batch": lambda text: f"{sum(MAIN.batch([db.exec_stmt(NOTE, [l]) for l in text.splitlines()]))}\n",
    "POST notes/delete-in-read": lambda _: f"{len(MAIN.query('DELETE FROM notes RETURNING id'))}\n",
    "POST sneaky": lambda _: kept(
        "INSERT INTO notes (body) VALUES ('sneaky')", "/* done */ commit", "INSERT INTO notes (body) VALUES ('after')"
    ),
    "POST orphan": lambda _: kept(
        "INSERT INTO notes (body) VALUES ('tagged')", "INSERT INTO tags (note, tag) VALUES (999, 'x')"
    ),
    "GET tags": lambda _: count("tags"),
    "GET types": lambda _: types(),
    "GET error": lambda _: f"{MAIN.query('SELEC 1')}\n",
    "GET big": lambda _: f"{len(MAIN.query(BIG))}\n",
    "POST many": lambda _: f"{len(MAIN.read([db.query_stmt('SELECT 1')] * 11))}\n",
    # One write by itself, and a second, outside client of the same database.
    "POST notes/clear": lambda _: f"{MAIN.exec('DELETE FROM notes')}\n",
    "GET nowhere": lambda _: f"{db.Client('nobody/a').exec('DELETE FROM notes')}\n",
}


def answer(method, route, text):
    try:
        return ROUTES[f"{method} {route}"](text)
    except db.DbError as e:
        if e.kind == "sql":
            said = f"sql {e.sql_kind} {'commit' if e.statement is None else e.statement}"
        elif e.kind == "not-allowed":
            said = f"not-allowed {e.statement}"
        else:
            said = f"refused {e.status}" if e.kind == "refused" else e.kind
        return Response(said + "\n", 400)
