"""`GET /mysql/<question>?<table>`: what every SDK's MySQL client must answer
alike (../mysql-actor/src/langs.rs is the Rust one;
crates/wasmkeep-server/tests/connect_langs.rs asks)."""

from wasmkeep import mysql

INSERT = "INSERT INTO {} (v, n) VALUES (?, ?)"
AGAIN = "INSERT INTO {} (id, v) VALUES (?, ?)"
COUNT = "SELECT count(*) FROM {}"
CREATE = "CREATE TABLE {} (id BIGINT AUTO_INCREMENT PRIMARY KEY, v TEXT, n DECIMAL(10,2))"
SERIES = "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 900) SELECT i FROM s"


def yes(b):
    return "yes" if b else "no"


def cell(v):
    if v is None:
        return "null"
    return v.hex() if isinstance(v, bytes) else str(v)


def did(c):
    return f"{c.rows} {'-' if c.last_insert_id is None else c.last_insert_id}"


def values(table):
    r = mysql.query(
        "main",
        """SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, CAST(? AS DECIMAL(10,2)),
        CAST(? AS CHAR), CAST(? AS BINARY), JSON_EXTRACT(?, '$'), CAST(? AS DATE),
        CAST(? AS TIME), CAST(? AS DATETIME(6)), CAST(? AS SIGNED), ?""",
        [
            -9000000000,
            2**64 - 1,
            mysql.float32(1.5),
            -2.25,
            mysql.decimal("-12.50"),
            "héllo",
            bytes([0, 1, 254, 255]),
            mysql.json('{"a": [1, 2]}'),
            mysql.date("2026-11-14"),
            mysql.time("-838:59:59"),
            mysql.datetime("2026-11-14T13:05:00.123456"),
            True,
            None,
        ],
    )
    return " | ".join(cell(v) for v in r.rows[0])


def rows(table):
    r = mysql.query("main", f"SELECT id, v, n, v AS id FROM {table} ORDER BY 1")
    lines = [",".join(f"{c.name}:{c.type_code}" for c in r.columns)]
    for i in range(len(r)):
        named = [cell(r.get(i, n)) if r.column(n) is not None else "none" for n in ("id", "v", "n", "missing")]
        lines.append(" ".join(named))
    return " / ".join(lines)


def batch(t):
    first, second = mysql.batch(
        "main", [mysql.exec_stmt(INSERT.format(t), [None, None]), mysql.query_stmt(COUNT.format(t))]
    )
    return f"{did(first)} {cell(second.rows[0][0])}"


QUESTIONS = {
    "setup": lambda t: did(mysql.exec("main", CREATE.format(t))),
    "insert": lambda t: did(mysql.exec("main", INSERT.format(t), ["déjà", mysql.decimal("12.50")])),
    "again": lambda t: did(mysql.exec("main", AGAIN.format(t), [1, "b"])),
    "count": lambda t: cell(mysql.query("main", COUNT.format(t)).rows[0][0]),
    "values": values,
    "rows": rows,
    "batch": batch,
    "batch-fails": lambda t: mysql.batch(
        "main", [mysql.exec_stmt(INSERT.format(t), ["c", None]), mysql.exec_stmt(AGAIN.format(t), [1, "b"])]
    ),
    "refused": lambda t: mysql.exec("main", "BEGIN"),
    "nowhere": lambda t: mysql.query("nowhere", "SELECT 1"),
    "down": lambda t: mysql.query("down", "SELECT 1"),
    "late": lambda t: mysql.query("main", "SELECT SLEEP(5)", timeout_ms=200),
    "large": lambda t: mysql.query("main", SERIES),
}


def answer(question, table):
    if question not in QUESTIONS:
        return "no such question"
    try:
        return str(QUESTIONS[question](table))
    except mysql.MysqlError as e:
        codes = f"{'-' if e.code is None else e.code} {e.sqlstate or '-'}"
        return f"{e.kind} {codes} {yes(e.unknown_outcome)} {yes(e.safe_to_retry)}: {e}"
