import { createServer } from "node:http2";
import { createEndpointHandler, handlers, object } from "@restatedev/restate-sdk";

const ledger = object({
  name: "ledger",
  handlers: {
    // By default every call carries the whole state, up to 32 MiB, and ours
    // gains a key for each write. Only the value is needed each time.
    increment: handlers.object.exclusive({ state: { preload: ["value"] } }, async (ctx, id) => {
      const key = "id:" + id;
      const prior = await ctx.get(key);
      if (prior !== null) return prior;
      const seq = (await ctx.get("value") ?? 0) + 1;
      ctx.set("value", seq);
      ctx.set(key, seq);
      return seq;
    }),
    async read(ctx) {
      const value = await ctx.get("value") ?? 0;
      const rows = [];
      for (const key of await ctx.stateKeys()) {
        if (key.startsWith("id:")) rows.push([await ctx.get(key), key.slice(3)]);
      }
      rows.sort(([a], [b]) => a - b);
      if (rows.length !== value || rows.some(([seq], i) => seq !== i + 1)) return "invalid";
      return rows.map(([seq, id]) => `${seq} ${id}`).join("\n");
    }
  }
});

createServer(createEndpointHandler({ services: [ledger] }))
  .listen(Number(process.env.PORT), "127.0.0.1");
