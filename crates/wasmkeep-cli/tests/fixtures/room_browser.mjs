// A browser that has a room open, for numbers_restored.rs: the SDK's own RoomClient,
// built as an app builds it, over Node's WebSocket and fetch. One line for each thing
// that the page would show or take away.
//   node room_browser.mjs SDK HOST:PORT
import { pathToFileURL } from "node:url";
import { join } from "node:path";
const [sdk, host] = process.argv.slice(2);
const { build } = await import(pathToFileURL(join(sdk, "node_modules/esbuild/lib/main.js")).href);
const bundle = await build({ entryPoints: [join(sdk, "src/room-client.ts")], bundle: true, write: false, format: "esm", platform: "browser", target: "es2022" });
const { RoomClient } = await import(`data:text/javascript;base64,${Buffer.from(bundle.outputFiles[0].text).toString("base64")}`);
const say = (...line) => console.log(line.join(" "));
new RoomClient({
    join: `ws://${host}/rooms/lobby/join?name=browser`,
    history: `http://${host}/rooms/lobby/history?name=browser`,
    onState: state => say("state", state),
    // The example writes "NAME: TEXT".
    onMessage: (_, body) => say("message", body.replace(/^writer: /, "")),
    onLost: (first, last) => say("void", `${first}-${last}`),
    onReset: () => say("reset"),
    onError: error => say("error", error),
}).connect();
