"""`GET /pg/<question>?<table>`: what every SDK's PostgreSQL client must answer
alike (../pg-actor/src/langs.rs is the Rust one;
crates/wasmkeep-server/tests/connect_langs.rs asks)."""

from wasmkeep import pg, pg_transactions


def yes(b):
    return "yes" if b else "no"


def failed(e):
    return f"{e.kind} {e.sqlstate or '-'} {yes(e.unknown_outcome)} {yes(e.safe_to_retry)}: {e}"


def attempt(f, *args):
    try:
        return str(f(*args))
    except pg.PgError as e:
        return failed(e)


def cell(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return yes(v).replace("yes", "true").replace("no", "false")
    return v.hex() if isinstance(v, bytes) else str(v)


def count(table):
    return cell(pg.query("main", f"SELECT count(*) FROM {table}").rows[0][0])


def values(table):
    r = pg.query(
        "main",
        """SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8, $7::text,
        $8::bytea, $9::numeric, $10::uuid, $11::jsonb, $12::date, $13::time,
        $14::timestamp, $15::timestamptz, $16::text::inet, $17::int4""",
        [
            True,
            pg.int16(-7),
            pg.int32(123456),
            -9000000000,
            pg.float32(1.5),
            -2.25,
            "héllo",
            bytes([0, 1, 254, 255]),
            pg.numeric("-12.50"),
            pg.uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            pg.json('{"a": [1, 2]}'),
            pg.date("2026-11-14"),
            pg.time("13:05:00.25"),
            pg.timestamp("2026-11-14 13:05:00.123456"),
            pg.timestamptz(1763125500123456),
            "10.0.0.1",
            None,
        ],
    )
    return " | ".join(cell(v) for v in r.rows[0])


def rows(table):
    r = pg.query("main", f"SELECT id, v, n, v AS id FROM {table} ORDER BY 1")
    lines = [",".join(f"{c.name}:{c.type_oid}" for c in r.columns)]
    for i in range(len(r)):
        named = [cell(r.get(i, n)) if r.column(n) is not None else "none" for n in ("id", "v", "n", "missing")]
        lines.append(" ".join(named))
    return " / ".join(lines)


def transaction(how, table):
    """A transaction left in each of its ways, then what the table has."""
    insert = f"INSERT INTO {table} (id) VALUES ($1)"
    with pg_transactions.begin("main") as tx:
        changed = tx.exec(insert, [10])
        plain = attempt(pg.exec, "main", insert, [11]).split(" ")[0]
        seen = cell(tx.query(f"SELECT count(*) FROM {table}").rows[0][0])
        if how == "tx-aborted":
            again = attempt(tx.exec, insert, [10])
            after = attempt(tx.commit).replace("None", "committed")
            return f"{again} ; {after} ; {count(table)}"
        if how == "tx-commit":
            tx.commit()
        if how == "tx-rollback":
            tx.rollback()
    return f"{changed} {plain} {seen} {count(table)}"


def batch(table):
    first, second = pg.batch(
        "main",
        [
            pg.exec_stmt(INSERT.format(table), [2, None, None]),
            pg.query_stmt(f"SELECT count(*) FROM {table}"),
        ],
    )
    return f"{first} {cell(second.rows[0][0])}"


INSERT = "INSERT INTO {} (id, v, n) VALUES ($1, $2, $3)"
ONE = [1, "déjà", pg.numeric("12.50")]

QUESTIONS = {
    "setup": lambda t: pg.exec("main", f"CREATE TABLE {t} (id int8 PRIMARY KEY, v text, n numeric)"),
    "insert": lambda t: pg.exec("main", INSERT.format(t), ONE),
    "count": count,
    "values": values,
    "rows": rows,
    "batch": batch,
    "batch-fails": lambda t: pg.batch(
        "main", [pg.exec_stmt(INSERT.format(t), [3, "c", None]), pg.exec_stmt(INSERT.format(t), ONE)]
    ),
    "refused": lambda t: pg.exec("main", "BEGIN"),
    "nowhere": lambda t: pg.query("nowhere", "SELECT 1"),
    "down": lambda t: pg.query("down", "SELECT 1"),
    "late": lambda t: pg.query("main", "SELECT pg_sleep(5)", timeout_ms=200),
    "large": lambda t: pg.query("main", "SELECT generate_series(1, 1000)"),
}


def answer(question, table):
    if question.startswith("tx-"):
        return attempt(transaction, question, table)
    return attempt(QUESTIONS[question], table) if question in QUESTIONS else "no such question"
