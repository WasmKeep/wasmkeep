import { openRoom, type OpenRoom } from '@wasmkeep/sdk/browser';
const el = (id: string) => document.getElementById(id)!;
const input = (id: string) => el(id) as HTMLInputElement;
let lobby: OpenRoom | undefined, socket: WebSocket | undefined;
function show() {
  const { messages, state } = lobby!.get();
  el('state').textContent = state;
  // Text, never HTML: anybody can write here.
  el('messages').replaceChildren(...messages.map(m => { const li = document.createElement('li'); li.textContent = m.body; return li; }));
  el('messages').scrollTop = el('messages').scrollHeight;
}
(el('signin') as HTMLFormElement).onsubmit = event => {
  event.preventDefault();
  // Another name is another user: the room is closed first, so nothing that waits goes out as them.
  lobby?.close();
  document.cookie = `name=${input('name').value}; path=/; SameSite=Lax`;
  lobby = openRoom('/rooms/lobby', { onError: error => { el('error').textContent = String(error); }, socket: url => socket = new WebSocket(url) as any });
  lobby.subscribe(show);
  show();
  for (const id of ['text', 'submit', 'drop']) input(id).disabled = false;
};
el('drop').onclick = () => socket?.close();
(el('send') as HTMLFormElement).onsubmit = async event => {
  event.preventDefault();
  const text = input('text').value;
  input('text').value = '';
  // It waits while the room is away, and goes out once.
  try { await lobby!.send(text); el('error').textContent = ''; } catch (error) { el('error').textContent = String(error); }
};
