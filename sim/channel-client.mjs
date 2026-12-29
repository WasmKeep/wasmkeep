// Replay a writer's batches against the browser client with a controlled
// reconnect clock. Each argument is one wire message as JSON text or a byte array.
import assert from "node:assert/strict";
import { createRequire } from "node:module";

const sdk = createRequire(new URL("../sdks/typescript/package.json", import.meta.url));
const { outputFiles } = sdk("esbuild").buildSync({
    entryPoints: [sdk.resolve("./src/channels-client.ts")],
    format: "esm", write: false,
});
const { ChannelClient, PROTOCOL } = await import("data:text/javascript;base64," +
    Buffer.from(outputFiles[0].contents).toString("base64"));

const [scenario, ...frames] = process.argv.slice(2);
const sent = [], timers = [], messages = [];
const socket = {
    protocol: PROTOCOL,
    send: text => sent.push(JSON.parse(text)),
    close: () => assert.fail("socket closed"),
};
const client = new ChannelClient({
    url: "ws://example.test/channels", socket: () => socket,
    random: () => 0,
    clock: { now: () => 0, set: fn => timers.push(fn), clear: () => {} },
});
const receive = data => socket.onmessage({ data });
const control = frame => receive(JSON.stringify(frame));
const welcome = scenario === "welcome";
const count = welcome ? 9 : 1;
for (let c = 1; c <= count; c++) {
    client.subscribe("/room/" + c, { onMessage: data => messages.push([c, data]) });
}
socket.onopen();
control({ t: "hello", v: 1, max: 32, pending: 4, w: 65536, m: 16 });
for (let c = 1; c < count; c++) control({ t: "open", c });
assert.equal(sent.length, count);
for (const frame of frames) {
    receive(frame.startsWith("[") ? Uint8Array.from(JSON.parse(frame)).buffer : frame);
}
if (welcome) {
    assert.deepEqual(messages, [[9, "welcome"]]);
} else {
    assert.equal(timers.length, 1);
    timers[0]();
    assert.equal(sent.length, 2);
    assert.equal(sent[1].t, "sub");
    assert.equal(sent[1].p, sent[0].p);
    assert.equal(sent[1].c, 2);
}
