// The database pattern's client (ADR 0029): reaches a database actor over
// `actors.call`, as the Rust SDK's `db::Client`. No storage import, so the
// unit tests run it under node against fake actors.

import { callKnown } from "./call";
import { rowObject } from "./sql-value";
import {
  DbError,
  type Outcome,
  type Param,
  READ,
  type Rows,
  type Statement,
  MIGRATE,
  type Named,
  WRITE,
  codeOf,
  decodeMigrated,
  decodeReply,
  encodeNamed,
  explaining,
  migrateCallFailed,
  named,
} from "./db-wire";

export interface ClientOptions {
  /** The schema, for a database whose class is `db.wasm` of a release:
   * statements, in order. A request to a database that has not applied them all
   * brings them first, and is then sent again. Only ever append to the list, and
   * give the same one to every client of the database.
   *
   * A list that is a beginning of what is applied goes on, so old code works while
   * a deploy rolls: a migration must leave the version before working. */
  migrations?: readonly string[];
}

/** Reaches one database actor. Cheap to create. */
export class Client {
  /** The database at `address` (`class/name`, such as `db/main`). If the
   * name comes from a request (one database per tenant), check it against
   * the names you serve first. */
  constructor(readonly address: string, options: ClientOptions = {}) {
    this.migrations = options.migrations ?? [];
  }

  private readonly migrations: readonly string[];
  /** Made at the first request: a front has a new client for each. */
  private list?: { named: Named | undefined };

  /** Applies the migrations that the database lacks, each once and in its own
   * durable transaction; how many. For a deploy step: a slow one is then in no
   * user's request. */
  migrate(): number {
    if (this.migrations.length === 0) return 0;
    const r = this.post(MIGRATE, JSON.stringify({ migrations: this.migrations }));
    if ("error" in r) throw migrateCallFailed(r.error);
    return decodeMigrated(r.reply.status, r.reply.body);
  }

  private post(path: string, body: string) {
    return callKnown(this.address, "POST", path, [["content-type", "application/json"]], new TextEncoder().encode(body));
  }

  /** Runs one read; returns its rows. A read never changes the database:
   * it runs in a transaction that is rolled back. */
  query(sql: string, params: Param[] = []): Rows {
    const [r] = this.read([{ sql, params, rows: true }]);
    if (!("columns" in r)) throw new DbError("refused", "malformed reply from database", { status: 200 });
    return r;
  }

  /** Runs one write, durably; returns the number of rows it changed. */
  exec(sql: string, params: Param[] = []): number {
    const [r] = this.batch([{ sql, params }]);
    if (!("changes" in r)) throw new DbError("refused", "malformed reply from database", { status: 200 });
    return r.changes;
  }

  /** Runs `statements` in order in one transaction, committed durably once
   * all succeed: all are kept, or none. One outcome per statement. */
  batch(statements: readonly Statement[]): Outcome[] {
    return this.send(WRITE, statements);
  }

  /** Runs reads in order in one transaction, so they see the same data; it
   * is rolled back, so nothing they do is kept. */
  read(statements: readonly Statement[]): Outcome[] {
    return this.send(READ, statements);
  }

  private send(path: string, statements: readonly Statement[]): Outcome[] {
    this.list ??= { named: named(this.migrations) };
    const body = encodeNamed(statements, this.list.named);
    const ask = () => {
      const r = this.post(path, body);
      if ("error" in r) throw new DbError("call", r.error);
      return r.reply;
    };
    let reply = ask();
    if (this.list.named === undefined) return decodeReply(reply.status, reply.body, statements);
    // Nothing ran: the migrations, then the same request.
    if (reply.status === 409 && codeOf(reply.body) === "migrate-first") {
      this.migrate();
      reply = ask();
    }
    return explaining(reply.body, () => decodeReply(reply.status, reply.body, statements));
  }
}

/** Rows as objects keyed by column name (a repeated column name keeps its
 * last value: read `rows` for those). */
export function objects(result: Rows): Record<string, unknown>[] {
  return result.rows.map((row) => rowObject<unknown>(result.columns, row));
}
