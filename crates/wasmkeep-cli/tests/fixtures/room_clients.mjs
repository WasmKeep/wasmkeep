// Clients of a big room, for numbers_restored/groups.rs: each joins again a second after it was
// refused or closed. Every half second one line, for each half of the space that a room gives
// out to its edges: how many clients are connected, how often one was refused, and closed, and the last
// message that all of the half have. Then how often a client that stayed got a message whose
// predecessor it did not have.
//   node room_clients.mjs URL FROM TO     URL: ws://HOST/join?name=   (the name comes after it)
const [url, from, to] = process.argv.slice(2);
const mask = (1n << 64n) - 1n;
// directory::point: FNV-1a, then fmix64.
function point(key) {
    let h = 0xcbf29ce484222325n;
    for (const b of new TextEncoder().encode(key))
        h = ((h ^ BigInt(b)) * 0x100000001b3n) & mask;
    h ^= h >> 33n;
    h = (h * 0xff51afd7ed558ccdn) & mask;
    h ^= h >> 33n;
    h = (h * 0xc4ceb9fe1a85ec53n) & mask;
    return h ^ (h >> 33n);
}
let gaps = 0;
const halves = [0, 1].map(() => ({ refused: 0, closed: 0, clients: [] }));
function join(client, half) {
    const socket = new WebSocket(url + client.name);
    let ready = false;
    client.last = 0;
    socket.onmessage = event => {
        const frame = JSON.parse(event.data);
        if (frame.t === "m" && client.last && frame.n > client.last + 1)
            gaps++;
        if (frame.t === "m")
            client.last = Math.max(client.last, frame.n + frame.m.length - 1);
        else if (frame.t === "ready")
            client.open = ready = true;
    };
    socket.onclose = () => {
        client.open = false;
        if (ready)
            half.closed++;
        else
            half.refused++;
        setTimeout(() => join(client, half), 1000);
    };
    socket.onerror = () => {};
}
for (let i = Number(from); i < Number(to); i++) {
    const client = { name: `client${i}`, open: false, last: 0 };
    const half = halves[Number(point(client.name) >> 63n)];
    half.clients.push(client);
    setTimeout(() => join(client, half), 10 * i);
}
setInterval(() => console.log(halves.map(h => [
    h.clients.filter(c => c.open).length, h.refused, h.closed, Math.min(...h.clients.map(c => c.open ? c.last : 0)),
].join(" ")).join(" ") + ` gaps=${gaps}`), 500);
