#!/usr/bin/env node
// The browser's client in a real browser, over WebDriver: the React todos and the big room of
// examples/, as `wasmkeep serve` serves them, with a node that dies, a page that is frozen,
// messages sent while the room is away, and a sign-in that ends. Then the React hooks alone.
//
//   node scripts/browser-test.mjs chrome|firefox
//
// Needs both examples built (npm run build), with `big-room.wasm` and `directory.wasm` in each
// (or built from here: examples/patterns/big-room and examples/sharded-kv/directory, or among the
// guests in WASMKEEP_TEST_GUESTS), and the server (target/debug/wasmkeep, or WASMKEEP_BIN). The browser and its driver are the machine's:
// chromedriver or geckodriver on PATH, or in CHROMEWEBDRIVER or GECKOWEBDRIVER.
import { spawn } from 'node:child_process';
import { copyFileSync, existsSync, mkdtempSync, openSync, readFileSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const browser = process.argv[2];
if (!['chrome', 'firefox'].includes(browser)) { console.error('usage: node scripts/browser-test.mjs chrome|firefox'); process.exit(2); }
const work = mkdtempSync(join(tmpdir(), 'wasmkeep-browser-'));
const sleep = ms => new Promise(done => setTimeout(done, ms));
const port = () => new Promise(done => { const s = createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => done(port)); }); });
const children = new Set();
function start(command, args, log, cwd = root) {
  const child = spawn(command, args, { cwd, stdio: ['ignore', openSync(log, 'a'), openSync(log, 'a')] });
  children.add(child);
  child.on('error', e => { console.error(`${command}: ${e.message}`); process.exitCode = 1; });
  child.gone = new Promise(done => child.on('exit', () => { children.delete(child); done(); }));
  return child;
}
/** Waits until `there` is true or answers something. */
async function until(what, there, ms = 30000) {
  let last;
  for (const end = Date.now() + ms; Date.now() < end; await sleep(100)) {
    try { if (last = await there()) return last; } catch (e) { last = e.message; }
  }
  throw Error(`not within ${ms / 1000} s: ${what} (${JSON.stringify(last)})`);
}
/** An example as one node serves it. */
class App {
  constructor(name, port) { Object.assign(this, { name, port, dir: join(root, 'examples', name), url: `http://127.0.0.1:${port}`, log: join(work, `${name}.log`) }); }
  async start() {
    this.node = start(process.env.WASMKEEP_BIN ?? join(root, 'target/debug/wasmkeep'),
      ['serve', '--project', this.dir, '--listen', `127.0.0.1:${this.port}`, '--data-dir', join(work, `${this.name}-${this.port}`)], this.log);
    await until(`${this.name} serves`, async () => (await fetch(`${this.url}/_wasmkeep/ready`)).ok, 60000);
  }
  async kill() { this.node.kill('SIGKILL'); await this.node.gone; }
}
/** One window of the browser. */
class Page {
  static async open(url) {
    const page = new Page();
    // Geckodriver takes one session. Each user needs separate cookies.
    page.driver = chromeDriver ?? await openDriver();
    const capabilities = browser === 'chrome'
      ? { browserName: 'chrome', 'goog:chromeOptions': { args: ['--headless=new', '--no-sandbox', '--disable-gpu', '--disable-dev-shm-usage'], ...(process.env.CHROME_BIN ? { binary: process.env.CHROME_BIN } : {}) } }
      : { browserName: 'firefox', 'moz:firefoxOptions': { args: ['-headless'] } };
    page.id = (await page.ask('POST', '/session', { capabilities: { alwaysMatch: capabilities } })).sessionId;
    await page.go(url);
    return page;
  }
  async ask(method, path, body) {
    const r = await fetch(this.driver.url + (path === '/session' ? path : `/session/${this.id}${path}`), { method, headers: { 'content-type': 'application/json' }, ...(body ? { body: JSON.stringify(body) } : {}) });
    const { value } = await r.json();
    if (value?.error) throw Error(`${value.error}: ${value.message.split('\n')[0]}`);
    return value;
  }
  go(url) { return this.ask('POST', '/url', { url }); }
  /** Runs `code` in the page, with `args`. */
  run(code, ...args) { return this.ask('POST', '/execute/sync', { script: code, args }); }
  text(css) { return this.run('return document.querySelector(arguments[0])?.innerText ?? ""', css); }
  async type(css, text) {
    const element = Object.values(await this.ask('POST', '/element', { using: 'css selector', value: css }))[0];
    await this.ask('POST', `/element/${element}/clear`, {});
    await this.ask('POST', `/element/${element}/value`, { text });
  }
  async click(css) {
    const element = Object.values(await this.ask('POST', '/element', { using: 'css selector', value: css }))[0];
    await this.ask('POST', `/element/${element}/click`, {});
  }
  async close() {
    await this.ask('DELETE', '');
    if (browser === 'firefox') {
      this.driver.child.kill();
      await this.driver.child.gone;
    }
  }
}
let chromeDriver;
async function openDriver() {
  const at = await port(), name = browser === 'chrome' ? 'chromedriver' : 'geckodriver';
  const own = join(process.env[browser === 'chrome' ? 'CHROMEWEBDRIVER' : 'GECKOWEBDRIVER'] ?? '', name);
  const child = start(existsSync(own) ? own : name, [`--port=${at}`], join(work, 'driver.log'));
  const url = `http://127.0.0.1:${at}`;
  await until(`${name} answers`, async () => (await (await fetch(`${url}/status`)).json()).value.ready);
  return { url, child };
}
// The room's classes, from the prebuilt guests of the tests, or from here.
const built = process.env.WASMKEEP_TEST_GUESTS;
for (const [file, dir, name] of [['big-room.wasm', 'examples/patterns/big-room', 'patterns_big_room'], ['directory.wasm', 'examples/sharded-kv/directory', 'sharded_kv_directory']]) {
  const from = [built && join(built, `${name}.wasm`), join(root, dir, `target/wasm32-wasip2/release/${name}.wasm`)].find(path => path && existsSync(path));
  for (const app of ['react-todos', 'ts-big-room'])
    if (from) copyFileSync(from, join(root, 'examples', app, file));
}

/** What a change of one page does in another, through a node's death and a frozen page. */
async function todos() {
  const app = new App('react-todos', await port());
  await app.start();
  const one = await Page.open(`${app.url}/l/shared`), two = await Page.open(`${app.url}/l/shared`);
  const shows = (page, text) => until(`the page shows "${text}"`, async () => (await page.text('main')).includes(text));
  const add = async text => { const r = await fetch(`${app.url}/actor/todos/shared/`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text }) }); assert.equal(r.status, 201); };
  await shows(one, 'Nothing to do');
  await shows(two, 'Nothing to do');
  await one.type('#new-todo', 'from the first');
  await one.click('form button');
  await shows(one, 'from the first');
  await shows(two, 'from the first');
  console.log('  ok: a change in one window shows in the other');
  await app.kill();
  await sleep(1000);
  await app.start();
  await add('after the node died');
  for (const page of [one, two]) await shows(page, 'after the node died');
  await add('and again');
  for (const page of [one, two]) await shows(page, 'and again');
  console.log('  ok: both come back after the node died, and miss nothing');
  if (browser === 'chrome') {
    const cdp = (cmd, params) => two.ask('POST', '/goog/cdp/execute', { cmd, params });
    await cdp('Page.setWebLifecycleState', { state: 'frozen' });
    await add('while it was frozen');
    await shows(one, 'while it was frozen');
    await cdp('Page.setWebLifecycleState', { state: 'active' });
    await shows(two, 'while it was frozen');
    console.log('  ok: a page that was frozen catches up');
  }
  // Another list is another room, and nothing of the first shows.
  await two.go(`${app.url}/l/other`);
  await shows(two, 'Nothing to do');
  await one.close();
  await two.close();
  await app.kill();
}
/** Messages, a dropped connection, and a sign-in that ends. */
async function room() {
  const app = new App('ts-big-room', await port());
  await app.start();
  const ann = await Page.open(app.url), bob = await Page.open(app.url);
  const lines = page => page.run('return [...document.querySelectorAll("#messages li")].map(li => li.textContent)');
  const state = (page, want) => until(`the state is ${want}`, async () => await page.text('#state') === want);
  const say = async (page, text) => { await page.type('#text', text); await page.click('#submit'); };
  for (const [page, name] of [[ann, 'ann'], [bob, 'bob']]) {
    await page.type('#name', name);
    await page.click('#signin button');
    await state(page, 'ready');
  }
  await say(ann, 'hello <b>all</b>');
  for (const page of [ann, bob]) await until('both read it', async () => (await lines(page)).includes('ann: hello <b>all</b>'));
  // One who comes later reads what was said.
  const late = await Page.open(app.url);
  await late.type('#name', 'late');
  await late.click('#signin button');
  await until('the last messages show', async () => (await lines(late)).includes('ann: hello <b>all</b>'));
  await late.close();
  console.log('  ok: a room, its last messages, and text that stays text');
  await app.kill();
  await state(ann, 'disconnected');
  for (const text of ['one', 'two', 'three']) await say(ann, text);
  await app.start();
  const said = ['ann: one', 'ann: two', 'ann: three'];
  for (const page of [ann, bob]) await until('what was sent while the room was away arrives', async () => (await lines(page)).filter(l => said.includes(l)).length >= 3);
  await sleep(2000);
  for (const page of [ann, bob]) assert.deepEqual((await lines(page)).filter(l => said.includes(l)), said, 'once, and in order');
  console.log('  ok: messages sent while the node was dead arrive once, in order');
  await ann.run('document.cookie = "name=; path=/; max-age=0"');
  await ann.click('#drop');
  await state(ann, 'signed-out');
  const { length } = readFileSync(app.log);
  await sleep(3000);
  assert.equal(await ann.text('#state'), 'signed-out');
  assert(readFileSync(app.log).length - length < 2000, 'and it asks no more');
  // Signed in again, the page goes on.
  await ann.type('#name', 'ann2');
  await ann.click('#signin button');
  await state(ann, 'ready');
  await say(ann, 'back');
  await until('bob reads it', async () => (await lines(bob)).includes('ann2: back'));
  console.log('  ok: a sign-in that ended stops the page, and a new one goes on');
  await ann.close();
  await bob.close();
  await app.kill();
}
/** The hooks' own page: a user who changes, and a room that closes with its component. */
async function hooks() {
  const { build } = await import(join(root, 'sdks/typescript/node_modules/esbuild/lib/main.js'));
  const { outputFiles: [page] } = await build({
    stdin: { resolveDir: root, loader: 'tsx', contents: `
      import { StrictMode, useState } from 'react';
      import { createRoot } from 'react-dom/client';
      import { useRoom, useLive } from './sdks/typescript/src/react';
      const w = window as any;
      w.open = 0; w.sends = []; w.loads = []; w.leaks = [];
      const socket = (url: string) => { const s = new WebSocket(url); s.addEventListener('open', () => w.open++); s.addEventListener('close', e => { if (s.wasOpen) w.open--; }); s.addEventListener('open', () => { s.wasOpen = true; }); return s as any; };
      function Room() {
        const [user, setUser] = useState('ann');
        w.setUser = setUser;
        const room = useRoom('/rooms/lobby', { user, socket });
        const live = useLive('/rooms/lobby', async () => { w.loads.push(user); return user; }, { user, socket });
        // Also not for one render: the node is dead, so all that bob could see is ann's.
        if (user === 'bob' && !w.back && (room.messages.length || live.data === 'ann')) w.leaks.push([room.messages.length, live.data]);
        w.send = (text: string) => { room.send(text).then(() => w.sends.push(text), e => w.sends.push(text + ': ' + e.message)); };
        return <><i id="hook-state">{room.state}</i><i id="hook-live">{live.data ?? 'nothing'}</i><ul id="hook-messages">{room.messages.map(m => <li key={m.key}>{m.body}</li>)}</ul></>;
      }
      const root = createRoot(document.body.appendChild(document.createElement('div')));
      root.render(<StrictMode><Room /></StrictMode>);
      w.unmount = () => root.unmount();` },
    bundle: true, write: false, format: 'iife', jsx: 'automatic', define: { 'process.env.NODE_ENV': '"development"' },
    nodePaths: [join(root, 'examples/react-todos/node_modules')],
  });
  const app = new App('ts-big-room', await port());
  await app.start();
  const one = await Page.open(app.url);
  const lines = () => one.run('return [...document.querySelectorAll("#hook-messages li")].map(li => li.textContent)');
  const state = want => until(`the hook's state is ${want}`, async () => await one.text('#hook-state') === want);
  const cookie = name => one.run('document.cookie = `name=${arguments[0]}; path=/`', name);
  await cookie('ann');
  await one.run(page.text);
  await state('ready');
  await until('two sockets, though StrictMode mounts twice', async () => await one.run('return open') === 2);
  await one.run('send("before")');
  await until('the message shows', async () => (await lines()).includes('ann: before'));
  await until('its data loaded', async () => await one.text('#hook-live') === 'ann');
  await app.kill();
  await state('disconnected');
  await one.run('send("of ann, not of bob")');
  await cookie('bob');
  await one.run('setUser("bob")');
  await until('nothing of ann shows', async () => (await lines()).length === 0 && await one.text('#hook-live') !== 'ann');
  await until('her message is given up', async () => (await one.run('return sends')).some(s => s.startsWith('of ann, not of bob: ')));
  assert.deepEqual(await one.run('back = true; return leaks'), []);
  await app.start();
  await state('ready');
  await one.run('send("of bob")');
  await until("bob's message shows", async () => (await lines()).includes('bob: of bob'));
  await until("bob's data", async () => await one.text('#hook-live') === 'bob');
  assert.deepEqual(await lines(), ['ann: before', 'bob: of bob'], 'and hers went out under no name');
  console.log('  ok: another user has a room of their own, and sends nothing of the last one');
  await one.run('unmount()');
  await until('no socket is left', async () => await one.run('return open') === 0);
  const loads = await one.run('return loads.length');
  await fetch(`${app.url}/rooms/lobby/publish?name=eve`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"id":"e","body":"later"}' }).then(r => assert.equal(r.status, 200));
  await sleep(1500);
  assert.equal(await one.run('return loads.length'), loads);
  console.log('  ok: a component that goes closes its room');
  await one.close();
  await app.kill();
}
try {
  if (browser === 'chrome') chromeDriver = await openDriver();
  for (const [name, test] of [['React todos', todos], ['a big room', room], ['the React hooks', hooks]]) {
    console.log(`${name}, in ${browser}`);
    await test();
  }
  console.log('the browser test passed');
} catch (e) {
  console.error(e);
  for (const log of ['react-todos.log', 'ts-big-room.log', 'driver.log'])
    if (existsSync(join(work, log))) console.error(`--- the end of ${log}\n${readFileSync(join(work, log), 'utf8').split('\n').slice(-25).join('\n')}`);
  process.exitCode = 1;
} finally {
  for (const child of children) child.kill('SIGKILL');
  await Promise.all([...children].map(child => child.gone));
  rmSync(work, { recursive: true, force: true });
}
