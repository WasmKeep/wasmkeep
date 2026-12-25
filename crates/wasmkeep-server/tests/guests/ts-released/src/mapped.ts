// The shards and the keeper of a sharded map as an app on a released TypeScript
// SDK deploys them, but that a change stands still where STOP_AT says, as if its
// node had died there. What the database holds is the released SDK's own work.
//
//   step:NAME   the source has just saved that step
//   later:NAME  the source is at that step, and has sent some pages or deleted a batch
//   call:OP     another actor has answered that call, and the source lost the answer
//
// Several, with commas: the first that comes.
import { env, kv, shard } from "@wasmkeep/sdk";

const config = { ...shard.defaultConfig, pageRows: 8, cleanRows: 8 };
const host = shard.host;

const stops = (): string[] => (env.get("STOP_AT") ?? "").split(",");
function source(): [string, bigint] | undefined {
  const [row] = host.query("SELECT step, pages FROM wasmkeep_shard_change WHERE id = 1 AND role = 'source'");
  return row && [row[0] as string, row[1] as bigint];
}

function alarm(): void {
  const at = stops(), was = source();
  const later = was && at.includes(`later:${was[0]}`) && (was[0] !== "copying" || was[1] >= 3n);
  if (later || (was && at.includes(`step:${was[0]}`))) {
    host.setAlarm(host.nowMs() + 100n);
    return;
  }
  let open = false;
  const died = (where: string) => { throw new Error(`stands still at ${where}`); };
  const saved = () => {
    const now = open ? undefined : `step:${source()?.[0]}`;
    if (now && at.includes(now)) died(now);
  };
  kv.mapped.onAlarmWith({
    ...host,
    exec(sql, params) {
      const n = host.exec(sql, params);
      if (sql === "BEGIN") open = true;
      if (sql === "COMMIT" || sql === "ROLLBACK") open = false;
      saved();
      return n;
    },
    execDurable(sql, params) {
      const n = host.execDurable(sql, params);
      if (sql === "COMMIT") open = false;
      saved();
      return n;
    },
    call(to, op, body) {
      const reply = host.call(to, op, body);
      if (at.includes(`call:${op}`)) died(`call:${op}`);
      return reply;
    },
  }, config);
}

export default { ...kv.defineMapped({ config }), alarm };
