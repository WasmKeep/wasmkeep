import { actors, broadcast, storage } from '@wasmkeep/sdk';
// One pusher per room, named as its room (`pusher/cha-0` for `room/cha-0`),
// with the room's own directory (`directory/bg:cha-0`). The scaling options
// are read once the pusher runs, so the directory comes from its own name.
const pusher = broadcast.definePusher({
  scaling: {
    get directory() { return `directory/bg:${actors.selfAddress().name}`; },
    edgeClass: 'edge',
    relayClass: 'relay',
    capacity: 150,
  },
});
export default { ...pusher, fetch(req) {
  // Persisted topology only, as examples/ts-big-room reports it.
  if (req.path === '/stats' && req.method === 'GET') {
    try {
      const rows = storage.query('SELECT data FROM wasmkeep_room_scale WHERE id=1');
      const state = JSON.parse(String(rows[0]?.data ?? '{}'));
      return { headers: { 'content-type': 'application/json' }, body: JSON.stringify({ edges: state.children?.length ?? 0, relays: state.relays?.length ?? 0 }) };
    } catch { return { body: '{"edges":0,"relays":0}' }; }
  }
  return pusher.fetch!(req);
} };
