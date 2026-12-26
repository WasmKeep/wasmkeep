import { actors, defineFront, json, room, unavailable } from '@wasmkeep/sdk/front';
import { page, browser } from './assets';
import { line, named } from './who';
export default defineFront({ fetch(req) {
  const get = req.method === 'GET', path = req.path.split('?')[0];
  if (get && path === '/') return {headers:{'content-type':'text/html; charset=utf-8'},body:page};
  if (get && path === '/client.js') return {headers:{'content-type':'text/javascript; charset=utf-8'},body:browser};
  // How many edges the lobby has now.
  if (get && path === '/stats') {
    try {
      return json({ head: room.historyJSON(new room.Client('room/lobby').history()).head, ...JSON.parse(actors.call('pusher/lobby', {path:'/stats'}).text()) });
    } catch (e) { return unavailable(e); }
  }
  // The join, the history and the publish of /rooms/lobby. There is one room: another name is refused.
  return room.serve(req, {
    path: '/rooms/',
    who: name => {
      const who = named(req.path, req.fields?.get('cookie') ?? '');
      return !who ? 401 : name === 'lobby' ? { name: who, write: true } : 403;
    },
    message: line,
  }) ?? {status:404};
} });
