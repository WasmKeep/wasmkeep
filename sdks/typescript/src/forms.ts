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
