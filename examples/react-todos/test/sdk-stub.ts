// What the actor takes from the SDK, without a host: it notes what the actor asks of its
// database and of its room, in order. scripts/test.mjs puts it in the place of "@wasmkeep/sdk".
export const json = (value: unknown, status = 200) => ({ status, body: JSON.stringify(value) });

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

export const actors = { selfAddress: () => ({ tenant: "default", class: "todos", name: "main" }) };

export const room = {
  Client: class {
    publish() {
      asked.push("publish");
    }
  },
};
