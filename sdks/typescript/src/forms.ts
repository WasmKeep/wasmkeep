/** The SDK's own tables, one form per pattern, in the form
 * `wasmkeep_schema` names (`./schema`): each pattern's init checks its
 * form, then creates the tables from these statements. Internal: not
 * exported by the package. `conformance/schema/patterns.json` lists them,
 * and `test/schema.test.ts` checks both agree. */
import type { Pattern } from "./schema";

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
