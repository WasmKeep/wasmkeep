/** The SDK's own tables, one form per pattern, in the form
 * `wasmkeep_schema` names (`./schema`): each pattern's init checks its
 * form, then creates the tables from these statements. Internal: not
 * exported by the package. `conformance/schema/patterns.json` lists them,
 * and `test/schema.test.ts` checks both agree. */
import type { Pattern } from "./schema";

const SERIES: readonly (readonly [string, string])[] = [["series", "TEXT"], ["count", "INTEGER"], ["sum", "INTEGER"]];
/** An aggregation node's tables. */
export const AGGREGATE: Pattern = {
    name: "aggregate",
    version: 1,
    tables: [
        ...["pending", "totals"].map(table => ({
            name: `wasmkeep_aggregate_${table}`,
            ddl: `CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_${table} (series TEXT PRIMARY KEY,count INTEGER NOT NULL,sum INTEGER NOT NULL)`,
            columns: SERIES,
        })),
        {
            name: "wasmkeep_aggregate_outbox",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_outbox (seq INTEGER PRIMARY KEY,body BLOB NOT NULL)",
            columns: [["seq", "INTEGER"], ["body", "BLOB"]],
        },
        {
            name: "wasmkeep_aggregate_children",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_children (child TEXT PRIMARY KEY,have INTEGER NOT NULL,durable INTEGER NOT NULL)",
            columns: [["child", "TEXT"], ["have", "INTEGER"], ["durable", "INTEGER"]],
        },
        {
            name: "wasmkeep_aggregate_meta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_meta (id INTEGER PRIMARY KEY CHECK(id=1),next_seq INTEGER NOT NULL,confirm_wait INTEGER NOT NULL,stats BLOB NOT NULL)",
            columns: [["id", "INTEGER"], ["next_seq", "INTEGER"], ["confirm_wait", "INTEGER"], ["stats", "BLOB"]],
        },
    ],
};
/** The `db` migrations' table. */
export const DB: Pattern = {
    name: "db",
    version: 1,
    tables: [
        {
            name: "wasmkeep_db_migrations",
            ddl: `CREATE TABLE IF NOT EXISTS wasmkeep_db_migrations (
            version INTEGER PRIMARY KEY,
            sql TEXT NOT NULL,
            applied_at INTEGER NOT NULL
        )`,
            columns: [["version", "INTEGER"], ["sql", "TEXT"], ["applied_at", "INTEGER"]],
        },
    ],
};
/** The directory's tables. */
export const DIRECTORY: Pattern = {
    name: "directory",
    version: 1,
    tables: [
        {
            name: "wasmkeep_directory_map",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_directory_map (id INTEGER PRIMARY KEY CHECK(id=1), owner TEXT NOT NULL, version INTEGER NOT NULL, last_op TEXT, last_result BLOB)",
            columns: [["id", "INTEGER"], ["owner", "TEXT"], ["version", "INTEGER"], ["last_op", "TEXT"], ["last_result", "BLOB"]],
        },
        {
            name: "wasmkeep_directory_entries",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_directory_entries (lo BLOB PRIMARY KEY CHECK(length(lo)=8), target TEXT NOT NULL, version INTEGER NOT NULL, meta BLOB NOT NULL)",
            columns: [["lo", "BLOB"], ["target", "TEXT"], ["version", "INTEGER"], ["meta", "BLOB"]],
        },
    ],
};
/** A room's tables. */
export const ROOM: Pattern = {
    name: "room",
    version: 1,
    tables: [
        {
            name: "wasmkeep_room_history",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_history (n INTEGER PRIMARY KEY,e INTEGER NOT NULL,at INTEGER NOT NULL,id TEXT UNIQUE,body TEXT NOT NULL)",
            columns: [["n", "INTEGER"], ["e", "INTEGER"], ["at", "INTEGER"], ["id", "TEXT"], ["body", "TEXT"]],
        },
        {
            name: "wasmkeep_room_epochs",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_epochs (e INTEGER PRIMARY KEY,base INTEGER NOT NULL)",
            columns: [["e", "INTEGER"], ["base", "INTEGER"]],
        },
    ],
};
/** An edge's table. */
export const ROOM_EDGE: Pattern = {
    name: "room.edge",
    version: 1,
    tables: [
        {
            name: "wasmkeep_edge",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_edge(id INTEGER PRIMARY KEY CHECK(id=1),config TEXT NOT NULL)",
            columns: [["id", "INTEGER"], ["config", "TEXT"]],
        },
    ],
};
/** A scaled pusher's tables. The Rust SDK's form declares `data` and
 * `args` BLOB (`conformance/schema/patterns.json`). */
export const ROOM_SCALE: Pattern = {
    name: "room.scale",
    version: 1,
    tables: [
        {
            name: "wasmkeep_room_scale",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_scale(id INTEGER PRIMARY KEY CHECK(id=1),data TEXT NOT NULL)",
            columns: [["id", "INTEGER"], ["data", "TEXT"]],
        },
        {
            name: "wasmkeep_room_ops",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_ops(id TEXT PRIMARY KEY,kind TEXT NOT NULL,step INTEGER NOT NULL,args TEXT NOT NULL)",
            columns: [["id", "TEXT"], ["kind", "TEXT"], ["step", "INTEGER"], ["args", "TEXT"]],
        },
        {
            name: "wasmkeep_room_windows",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_windows(name TEXT PRIMARY KEY,data TEXT NOT NULL)",
            columns: [["name", "TEXT"], ["data", "TEXT"]],
        },
        {
            name: "wasmkeep_pusher_migration",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_pusher_migration(id INTEGER PRIMARY KEY CHECK(id=1),step INTEGER NOT NULL)",
            columns: [["id", "INTEGER"], ["step", "INTEGER"]],
        },
    ],
};
/** The `change` table. `op` is the keeper's and is unknown until the
 * grant, so it may be null; `request` is the source's 16 random bytes. */
export const CHANGE_TABLE = `CREATE TABLE IF NOT EXISTS wasmkeep_shard_change (
 id INTEGER PRIMARY KEY CHECK (id = 1), role TEXT NOT NULL, op INTEGER, request BLOB, kind TEXT, entry BLOB, at BLOB, keep TEXT,
 lo BLOB NOT NULL, hi BLOB, peer TEXT, step TEXT NOT NULL, round INTEGER NOT NULL, have INTEGER, cursor BLOB NOT NULL, last_id BLOB NOT NULL,
 sealed INTEGER NOT NULL, walked INTEGER, closed_at INTEGER, fence_after INTEGER NOT NULL, fence_wait INTEGER NOT NULL,
 retry_at INTEGER NOT NULL, backoff INTEGER NOT NULL, version INTEGER, cancel INTEGER NOT NULL, reopenings INTEGER NOT NULL,
 pages INTEGER NOT NULL, started INTEGER NOT NULL, closed_ms INTEGER NOT NULL)`;
/** A shard's tables. */
export const SHARD: Pattern = {
    name: "shard",
    version: 1,
    tables: [
        {
            name: "wasmkeep_shard_ranges",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_ranges (lo BLOB PRIMARY KEY CHECK (length(lo) = 8), hi BLOB CHECK (hi IS NULL OR length(hi) = 8), state TEXT NOT NULL, version INTEGER NOT NULL, held INTEGER NOT NULL DEFAULT 0)",
            columns: [["lo", "BLOB"], ["hi", "BLOB"], ["state", "TEXT"], ["version", "INTEGER"], ["held", "INTEGER"]],
        },
        {
            name: "wasmkeep_shard_change",
            ddl: CHANGE_TABLE,
            columns: [
                ["id", "INTEGER"], ["role", "TEXT"], ["op", "INTEGER"], ["request", "BLOB"], ["kind", "TEXT"], ["entry", "BLOB"], ["at", "BLOB"], ["keep", "TEXT"],
                ["lo", "BLOB"], ["hi", "BLOB"], ["peer", "TEXT"], ["step", "TEXT"], ["round", "INTEGER"], ["have", "INTEGER"], ["cursor", "BLOB"], ["last_id", "BLOB"],
                ["sealed", "INTEGER"], ["walked", "INTEGER"], ["closed_at", "INTEGER"], ["fence_after", "INTEGER"], ["fence_wait", "INTEGER"],
                ["retry_at", "INTEGER"], ["backoff", "INTEGER"], ["version", "INTEGER"], ["cancel", "INTEGER"], ["reopenings", "INTEGER"], ["pages", "INTEGER"],
                ["started", "INTEGER"], ["closed_ms", "INTEGER"],
            ],
        },
        {
            name: "wasmkeep_shard_delta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_delta (key BLOB PRIMARY KEY)",
            columns: [["key", "BLOB"]],
        },
        {
            name: "wasmkeep_shard_meta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_meta (id INTEGER PRIMARY KEY CHECK (id = 1), born INTEGER NOT NULL, version INTEGER NOT NULL, seen INTEGER NOT NULL DEFAULT 0, ended INTEGER NOT NULL DEFAULT 0, asks INTEGER NOT NULL DEFAULT 0)",
            columns: [["id", "INTEGER"], ["born", "INTEGER"], ["version", "INTEGER"], ["seen", "INTEGER"], ["ended", "INTEGER"], ["asks", "INTEGER"]],
        },
        {
            name: "wasmkeep_shard_outcome",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_outcome (request BLOB PRIMARY KEY, op INTEGER, result TEXT NOT NULL, at INTEGER NOT NULL)",
            columns: [["request", "BLOB"], ["op", "INTEGER"], ["result", "TEXT"], ["at", "INTEGER"]],
        },
    ],
};
/** A shard keeper's tables. */
export const SHARD_KEEPER: Pattern = {
    name: "shard.keeper",
    version: 1,
    tables: [
        {
            name: "wasmkeep_shard_keeper",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_keeper (id INTEGER PRIMARY KEY CHECK (id = 1), directory TEXT NOT NULL, next_shard INTEGER NOT NULL, next_op INTEGER NOT NULL, current INTEGER, last_ended INTEGER NOT NULL)",
            columns: [["id", "INTEGER"], ["directory", "TEXT"], ["next_shard", "INTEGER"], ["next_op", "INTEGER"], ["current", "INTEGER"], ["last_ended", "INTEGER"]],
        },
        {
            name: "wasmkeep_shard_grants",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, request INTEGER NOT NULL, caller TEXT NOT NULL, args BLOB NOT NULL, status INTEGER NOT NULL, answer BLOB NOT NULL, op INTEGER, state TEXT NOT NULL, change BLOB, target TEXT, version INTEGER, begun INTEGER NOT NULL, ended INTEGER, UNIQUE (caller, request))",
            columns: [
                ["seq", "INTEGER"], ["request", "INTEGER"], ["caller", "TEXT"], ["args", "BLOB"], ["status", "INTEGER"], ["answer", "BLOB"], ["op", "INTEGER"],
                ["state", "TEXT"], ["change", "BLOB"], ["target", "TEXT"], ["version", "INTEGER"], ["begun", "INTEGER"], ["ended", "INTEGER"],
            ],
        },
        {
            name: "wasmkeep_shard_callers",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_callers (caller TEXT PRIMARY KEY, last INTEGER NOT NULL)",
            columns: [["caller", "TEXT"], ["last", "INTEGER"]],
        },
    ],
};
/** The mapped key-value store's tables. */
export const SHARD_KV: Pattern = {
    name: "shard.kv",
    version: 1,
    tables: [
        {
            name: "wasmkeep_shard_kv",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_kv (key BLOB PRIMARY KEY, point BLOB NOT NULL CHECK (length(point) = 8), value BLOB NOT NULL, version INTEGER NOT NULL, expires_at INTEGER) WITHOUT ROWID",
            columns: [["key", "BLOB"], ["point", "BLOB"], ["value", "BLOB"], ["version", "INTEGER"], ["expires_at", "INTEGER"]],
        },
        {
            name: "wasmkeep_shard_kv_meta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_kv_meta (id INTEGER PRIMARY KEY CHECK (id = 1), seq INTEGER NOT NULL)",
            columns: [["id", "INTEGER"], ["seq", "INTEGER"]],
        },
    ],
};
/** Which incarnation each pattern's counter is of (`life.ts`). */
export const LIFE: Pattern = {
    name: "life",
    version: 1,
    tables: [
        {
            name: "wasmkeep_life",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_life (pattern TEXT PRIMARY KEY, own TEXT NOT NULL)",
            columns: [["pattern", "TEXT"], ["own", "TEXT"]],
        },
    ],
};
/** A workflow instance's tables. */
export const WORKFLOW: Pattern = {
    name: "workflow",
    version: 1,
    tables: [
        {
            name: "wasmkeep_wf",
            ddl:
                "CREATE TABLE IF NOT EXISTS wasmkeep_wf (id INTEGER PRIMARY KEY CHECK (id = 1), " +
                "status TEXT NOT NULL, run_id TEXT NOT NULL, input BLOB NOT NULL, output BLOB, " +
                "error TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, " +
                "finished_at INTEGER, unfinished_runs INTEGER NOT NULL DEFAULT 0)",
            columns: [
                ["id", "INTEGER"], ["status", "TEXT"], ["run_id", "TEXT"], ["input", "BLOB"], ["output", "BLOB"], ["error", "TEXT"],
                ["created_at", "INTEGER"], ["updated_at", "INTEGER"], ["finished_at", "INTEGER"], ["unfinished_runs", "INTEGER"],
            ],
        },
        {
            name: "wasmkeep_wf_step",
            ddl:
                "CREATE TABLE IF NOT EXISTS wasmkeep_wf_step (pos INTEGER PRIMARY KEY, " +
                "name TEXT NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL, result BLOB, " +
                "error TEXT, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER, wake_at INTEGER)",
            columns: [
                ["pos", "INTEGER"], ["name", "TEXT"], ["kind", "TEXT"], ["state", "TEXT"], ["result", "BLOB"], ["error", "TEXT"],
                ["attempts", "INTEGER"], ["next_attempt_at", "INTEGER"], ["wake_at", "INTEGER"],
            ],
        },
        {
            name: "wasmkeep_wf_event",
            ddl:
                "CREATE TABLE IF NOT EXISTS wasmkeep_wf_event (seq INTEGER PRIMARY KEY AUTOINCREMENT, " +
                "name TEXT NOT NULL, payload BLOB NOT NULL, received_at INTEGER NOT NULL, consumed_at_pos INTEGER)",
            columns: [["seq", "INTEGER"], ["name", "TEXT"], ["payload", "BLOB"], ["received_at", "INTEGER"], ["consumed_at_pos", "INTEGER"]],
        },
    ],
};
