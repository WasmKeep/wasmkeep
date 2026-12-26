// A big room's classes in TypeScript, deprecated in 0.21: a release has them in Rust.
// One component for all four; the class says which it is.
import { actors, broadcast, defineActor, storage, type ActorDefinition } from "@wasmkeep/sdk";

const pusher = broadcast.definePusher({ scaling: { directory: "directory/bg:lobby", edgeClass: "edge", relayClass: "relay", capacity: 150 } });
const classes: Record<string, ActorDefinition> = {
  room: broadcast.define(),
  edge: broadcast.defineEdge(),
  relay: broadcast.defineRelay(),
  pusher: {
    ...pusher,
    fetch(req) {
      if (req.path !== "/stats") return pusher.fetch!(req);
      try {
        const state = JSON.parse(String(storage.query("SELECT data FROM wasmkeep_room_scale WHERE id=1")[0]?.data ?? "{}"));
        return JSON.stringify({ edges: state.children?.length ?? 0, relays: state.relays?.length ?? 0 });
      } catch {
        return '{"edges":0,"relays":0}';
      }
    },
  },
};
const own = () => classes[actors.selfAddress().class];

export default defineActor({
  init: () => own().init?.(),
  alarm: () => own().alarm?.(),
  fetch: (req) => own().fetch!(req),
  websocket: {
    open: (id, path) => own().websocket?.open?.(id, path) ?? own().websocket !== undefined,
    message: (id, data) => own().websocket?.message?.(id, data),
    close: (id, code, reason) => own().websocket?.close?.(id, code, reason),
  },
});
