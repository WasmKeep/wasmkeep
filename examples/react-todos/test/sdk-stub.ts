// What the actor takes from the SDK, without a host: it notes what the actor asks of its
// database, in order. scripts/test.mjs puts it in the place of "@wasmkeep/sdk".
export { json } from "../../../sdks/typescript/src/request";

export const asked: string[] = [];

export const defineActor = <T>(definition: T): T => definition;

export const storage = {
  exec(sql: string) {
    asked.push(sql.split(" ")[0]);
  },
  query(sql: string) {
    asked.push(sql.split(" ")[0]);
    return [{ id: 1, text: "milk", done: 0 }];
  },
  flush() {
    asked.push("flush");
  },
};
