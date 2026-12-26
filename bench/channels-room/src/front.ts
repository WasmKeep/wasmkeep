import { acceptChannels, actors, broadcast, defineFront, describeError, isChannel, isChannelHandshake, isWebSocket } from '@wasmkeep/sdk/front';
import { api } from './api';
const directory = (room: string) => `directory/bg:${room}`;
export default defineFront({ fetch(req) {
  const upgrade = isChannelHandshake(req) ? 'channels' : isChannel(req) ? 'channel' : isWebSocket(req) ? 'websocket' : null;
  return api({
    accept: paths => acceptChannels(req, paths),
    join: (room, name, after) => new broadcast.Client(`room/${room}`).join(directory(room), name, after),
    publish: (room, messages) => new broadcast.Client(`room/${room}`).publish(messages),
    // The room renders the page's JSON; the front forwards it unread.
    history: (room, after, limit) => new broadcast.Client(`room/${room}`).historyJSON(after, limit),
    stats: room => {
      const r = new broadcast.Client(`room/${room}`);
      return { head: broadcast.historyJSON(r.history()).head, ...JSON.parse(actors.call(`pusher/${room}`, { path: '/stats' }).text()) };
    },
    revoke: (room, name) => {
      // The edge a join of `name` reaches now: the directory's answer, as
      // a hand-off. An edge whose range moved closed its sockets (4801).
      const to = new broadcast.Client(`room/${room}`).join(directory(room), name).headers ?? {};
      const cls = to['x-wasmkeep-handoff-class'], edge = to['x-wasmkeep-handoff-name'];
      if (!cls || !edge) throw Error('no edge for this name');
      const r = actors.call(`${cls}/${decodeURIComponent(edge)}`, { method: 'POST', path: '/bench/revoke', body: name });
      if (r.status !== 200) throw Error(`edge answered ${r.status}`);
      return JSON.parse(r.text()).closed;
    },
  }, describeError)({ method: req.method, path: req.path, upgrade, text: limit => req.text(limit) });
} });
