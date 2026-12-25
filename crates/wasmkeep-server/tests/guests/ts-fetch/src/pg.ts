// `GET /pg/<question>?<table>`: what every SDK's PostgreSQL client must answer
// alike (../../pg-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).
import * as pg from "@wasmkeep/sdk/pg";
import * as pgTransactions from "@wasmkeep/sdk/pg-transactions";

const yes = (b: boolean) => (b ? "yes" : "no");

function failed(e: unknown): string {
  if (!(e instanceof pg.PgError)) throw e;
  return `${e.kind} ${e.sqlstate ?? "-"} ${yes(e.unknownOutcome)} ${yes(e.safeToRetry)}: ${e.message}`;
}

function attempt(f: () => unknown): string {
  try {
    return String(f());
  } catch (e) {
    return failed(e);
  }
}

function cell(v: pg.PgValue | undefined): string {
  if (v === undefined) return "none";
  // On StarlingMonkey, bytes from the host are of another realm.
  if (ArrayBuffer.isView(v)) return [...(v as Uint8Array)].map((b) => b.toString(16).padStart(2, "0")).join("");
  return String(v);
}

const count = (table: string) => cell(pg.query("main", `SELECT count(*) FROM ${table}`).rows[0][0]);

function values(): string {
  const r = pg.query(
    "main",
    `SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8, $7::text,
      $8::bytea, $9::numeric, $10::uuid, $11::jsonb, $12::date, $13::time,
      $14::timestamp, $15::timestamptz, $16::text::inet, $17::int4`,
    [
      true,
      pg.int16(-7),
      pg.int32(123456),
      -9000000000,
      pg.float32(1.5),
      -2.25,
      "héllo",
      new Uint8Array([0, 1, 254, 255]),
      pg.numeric("-12.50"),
      pg.uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
      pg.json('{"a": [1, 2]}'),
      pg.date("2026-11-14"),
      pg.time("13:05:00.25"),
      pg.timestamp("2026-11-14 13:05:00.123456"),
      pg.timestamptz(1763125500123456n),
      "10.0.0.1",
      null,
    ],
  );
  return r.rows[0].map(cell).join(" | ");
}

function rows(table: string): string {
  const r = pg.query("main", `SELECT id, v, n, v AS id FROM ${table} ORDER BY 1`);
  const lines = r.rows.map((_, i) => ["id", "v", "n", "missing"].map((n) => cell(pg.get(r, i, n))).join(" "));
  return [r.columns.map((c) => `${c.name}:${c.typeOid}`).join(","), ...lines].join(" / ");
}

/** A transaction left in each of its ways, then what the table has. */
function transaction(how: string, table: string): string {
  const insert = `INSERT INTO ${table} (id) VALUES ($1)`;
  const tx = pgTransactions.begin("main");
  try {
    const changed = tx.exec(insert, [10]);
    const plain = attempt(() => pg.exec("main", insert, [11])).split(" ")[0];
    const seen = cell(tx.query(`SELECT count(*) FROM ${table}`).rows[0][0]);
    if (how === "tx-aborted") {
      const again = attempt(() => tx.exec(insert, [10]));
      const after = attempt(() => (tx.commit(), "committed"));
      return `${again} ; ${after} ; ${count(table)}`;
    }
    if (how === "tx-commit") tx.commit();
    if (how === "tx-rollback") tx.rollback();
    tx.close();
    return `${changed} ${plain} ${seen} ${count(table)}`;
  } finally {
    tx.close();
  }
}

/** Answers `question` (the path after /pg/) on `table`. */
export function answer(question: string, table: string): string {
  const insert = `INSERT INTO ${table} (id, v, n) VALUES ($1, $2, $3)`;
  const one = [1, "déjà", pg.numeric("12.50")];
  const questions: Record<string, () => unknown> = {
    setup: () => pg.exec("main", `CREATE TABLE ${table} (id int8 PRIMARY KEY, v text, n numeric)`),
    insert: () => pg.exec("main", insert, one),
    count: () => count(table),
    values,
    rows: () => rows(table),
    batch: () => {
      const [first, second] = pg.batch("main", [
        pg.execStmt(insert, [2, null, null]),
        pg.queryStmt(`SELECT count(*) FROM ${table}`),
      ]);
      return `${(first as { changed: number }).changed} ${cell((second as pg.Rows).rows[0][0])}`;
    },
    "batch-fails": () => pg.batch("main", [pg.execStmt(insert, [3, "c", null]), pg.execStmt(insert, one)]),
    refused: () => pg.exec("main", "BEGIN"),
    nowhere: () => pg.query("nowhere", "SELECT 1"),
    down: () => pg.query("down", "SELECT 1"),
    late: () => pg.query("main", "SELECT pg_sleep(5)", [], { timeoutMs: 200 }),
    large: () => pg.query("main", "SELECT generate_series(1, 1000)"),
  };
  if (question.startsWith("tx-")) return attempt(() => transaction(question, table));
  return question in questions ? attempt(questions[question]) : "no such question";
}
