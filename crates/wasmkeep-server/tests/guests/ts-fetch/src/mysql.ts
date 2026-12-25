// `GET /mysql/<question>?<table>`: what every SDK's MySQL client must answer
// alike (../../mysql-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).
import * as mysql from "@wasmkeep/sdk/mysql";

const yes = (b: boolean) => (b ? "yes" : "no");

function attempt(f: () => unknown): string {
  try {
    return String(f());
  } catch (e) {
    if (!(e instanceof mysql.MysqlError)) throw e;
    return `${e.kind} ${e.code ?? "-"} ${e.sqlstate ?? "-"} ${yes(e.unknownOutcome)} ${yes(e.safeToRetry)}: ${e.message}`;
  }
}

function cell(v: mysql.MysqlValue | undefined): string {
  if (v === undefined) return "none";
  // On StarlingMonkey, bytes from the host are of another realm.
  if (ArrayBuffer.isView(v)) return [...(v as Uint8Array)].map((b) => b.toString(16).padStart(2, "0")).join("");
  return String(v);
}

const did = (c: mysql.Changed) => `${c.changed} ${c.lastInsertId ?? "-"}`;

function values(): string {
  const r = mysql.query(
    "main",
    `SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, CAST(? AS DECIMAL(10,2)),
      CAST(? AS CHAR), CAST(? AS BINARY), JSON_EXTRACT(?, '$'), CAST(? AS DATE),
      CAST(? AS TIME), CAST(? AS DATETIME(6)), CAST(? AS SIGNED), ?`,
    [
      -9000000000,
      18446744073709551615n,
      mysql.float32(1.5),
      -2.25,
      mysql.decimal("-12.50"),
      "héllo",
      new Uint8Array([0, 1, 254, 255]),
      mysql.json('{"a": [1, 2]}'),
      mysql.date("2026-11-14"),
      mysql.time("-838:59:59"),
      mysql.datetime("2026-11-14T13:05:00.123456"),
      true,
      null,
    ],
  );
  return r.rows[0].map(cell).join(" | ");
}

function rows(table: string): string {
  const r = mysql.query("main", `SELECT id, v, n, v AS id FROM ${table} ORDER BY 1`);
  const lines = r.rows.map((_, i) => ["id", "v", "n", "missing"].map((n) => cell(mysql.get(r, i, n))).join(" "));
  return [r.columns.map((c) => `${c.name}:${c.typeCode}`).join(","), ...lines].join(" / ");
}

/** Answers `question` (the path after /mysql/) on `table`. */
export function answer(question: string, table: string): string {
  const insert = `INSERT INTO ${table} (v, n) VALUES (?, ?)`;
  const again = `INSERT INTO ${table} (id, v) VALUES (?, ?)`;
  const count = `SELECT count(*) FROM ${table}`;
  const columns = "id BIGINT AUTO_INCREMENT PRIMARY KEY, v TEXT, n DECIMAL(10,2)";
  const series = "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 900) SELECT i FROM s";
  const questions: Record<string, () => unknown> = {
    setup: () => did(mysql.exec("main", `CREATE TABLE ${table} (${columns})`)),
    insert: () => did(mysql.exec("main", insert, ["déjà", mysql.decimal("12.50")])),
    again: () => did(mysql.exec("main", again, [1, "b"])),
    count: () => cell(mysql.query("main", count).rows[0][0]),
    values,
    rows: () => rows(table),
    batch: () => {
      const [first, second] = mysql.batch("main", [mysql.execStmt(insert, [null, null]), mysql.queryStmt(count)]);
      return `${did(first as mysql.Changed)} ${cell((second as mysql.Rows).rows[0][0])}`;
    },
    "batch-fails": () => mysql.batch("main", [mysql.execStmt(insert, ["c", null]), mysql.execStmt(again, [1, "b"])]),
    refused: () => mysql.exec("main", "BEGIN"),
    nowhere: () => mysql.query("nowhere", "SELECT 1"),
    down: () => mysql.query("down", "SELECT 1"),
    late: () => mysql.query("main", "SELECT SLEEP(5)", [], { timeoutMs: 200 }),
    large: () => mysql.query("main", series),
  };
  return question in questions ? attempt(questions[question]) : "no such question";
}
