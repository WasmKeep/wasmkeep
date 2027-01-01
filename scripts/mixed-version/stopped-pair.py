"""Every node stopped, and the app started again by a later minor
version (ADR 0043): what the bucket and the nodes' own disks then hold. A
phase of scripts/mixed-version.sh, which gives it the binaries and the S3 server.

Two apps: one on the nodes a, b and c, and one of node d alone, whose records carry
no head, or whose state and files are encrypted from the start where the old release
can do that. The ledger writes to `strict`, `batched`, `peer-held` and (from 0.31)
`gated` classes even while the nodes are away. Each write has an id,
sent again until it is acknowledged. Beside them are plain writes, alarms (one that
fires at once, one that falls due while no node runs, one much later), files, rooms,
secrets, a configuration, actors that are deleted, and actors that sleep from the
first version on and are read for the first time by a later one.

- by default, forward only: the old release, then this checkout, then `finalize`;
- `--through BIN`: another release in between, whose upgrade nobody finalizes;
- `--shut-out`: once this checkout has served, the old release does not start and changes
  nothing: this checkout raised the floor;
- `--previous BIN`: before the finalize the release before this checkout serves what this
  one wrote, then this checkout again;
- `--kill`: the nodes of the old release are killed (SIGKILL) at one moment, with writes
  on a witness alone. This checkout does not start until each is fenced;
- `--lose-disk`: node c starts with an empty data directory after the old release;
- `--race`: before all that, on apps of their own, a node of the old release and one of this
  checkout start together, in each order of their writes that matters: never both serve;
- `--refused TEXT`: this checkout must not start, says TEXT, and changes nothing; the
  old release then goes on.

After each start, everything written so far is read back: each acknowledged write
once, through each node and from the bucket alone; each alarm once. After the finalize
the old release's backup is restored under another prefix, and compared too.
"""
import argparse
import hashlib
import http.client
import importlib.util
import json
import os
import pathlib
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time


def beside(name):
    """The module of the file `name`.py in this directory."""
    path = pathlib.Path(__file__).with_name(f'{name}.py')
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


HELD = beside('peer-held')
FILES = beside('sealed-files')
say, until, Stop = HELD.say, HELD.until, HELD.Stop
IDLE_SECS = 15
BIG = 9 << 20      # bytes of a file that is uploaded in parts
PER_CLASS = 3      # actors of each class that are written to all the time
AWAY = 25_000      # ms: an alarm set this long before a stop is due once no node runs
LATE = 240_000     # ms: one that some later version runs


def check(what, held, more=''):
    say('PASS' if held else 'FAIL', what if held else f'{what}: {more}')
    return held


# ------------------------------------------------------------------ pure parts
def ledger_classes(label, held):
    major, minor = map(int, label.split('.')[:2])
    classes = ['strict', 'batch'] + (['held'] if held else [])
    if (major, minor) >= (0, 31):
        classes.append('gated')
    return classes


def judge(sent, acked, exports):
    """What is wrong in `exports` (HELD.missing), in words, or nothing."""
    lost, other = HELD.missing(sent, acked, exports)
    words = [f'{len(lost)} acknowledged writes lost ({sorted(lost)[:8]})'] if lost else []
    return '; '.join(words + [f'{k} {v}' for k, v in sorted(other.items())])


def alarms_wrong(read):
    """Of {actor: (fired, attempts)}, each that did not run exactly once."""
    return {a: v for a, v in read.items() if v != ('1', '1')}


def counters_wrong(want, read):
    """Of {(actor, node): answer}, each that is not the count in `want`."""
    return {k: v for k, v in read.items() if v != str(want[k[0]])}


def summed(size):
    """What `GET /stream/KEY` of blob-routes.rs says of a file of `size` bytes."""
    whole, rest = divmod(size, 251)
    return f'size={size} read={size} sum={whole * sum(range(251)) + sum(range(rest))}'


# ------------------------------------------------------------------ one app and its nodes
class App(HELD.Cluster):
    """The nodes of one app, on the ports of scripts/mixed-version.sh."""

    def __init__(self, args, app, nodes, held, place=None):
        self.app, self.nodes, self.held = app, nodes, held
        place = args.dir / (place or nodes)
        place.mkdir()
        HELD.Cluster.__init__(self, argparse.Namespace(**{**vars(args), 'dir': place}))
        self.binary = {'old': args.old, 'new': args.new, 'through': args.through, 'previous': args.previous}
        self.labels = {'old': args.old_label, 'new': 'new', 'through': args.through_label, 'previous': args.previous_label}
        at = {n: args.port_base + i for i, n in enumerate('abcdef', 1)}
        self.port = {n: at[n] for n in nodes}
        self.cluster_port = {n: at[n] + 10 for n in nodes}
        self.metrics_port = {n: at[n] + 20 for n in nodes}
        self.proxy = {n: HELD.Proxy(self.upstream) for n in nodes}
        self.sealed = False
        self.key = []
        self.classes = ledger_classes(args.old_label, held)
        # What was written, and what is to be read of it.
        self.durable, self.plain, self.published = {}, {}, 0
        self.files, self.alarms, self.gone, self.secrets = {}, {}, [], {}
        self.asleep, self.config, self.down, self.clients = [], None, [], []
        self.again = ''  # after each node's letter, in its id

    def label(self, node):
        return f'{node} ({self.labels[self.side[node]]})'

    def start(self, node, side):
        for part in ('data', 'cache'):
            (self.dir / node / part).mkdir(mode=0o700, parents=True, exist_ok=True)
        (self.dir / node).chmod(0o700)
        command = [self.binary[side], 'serve', '--app', self.app, '--bucket', self.args.bucket, '--node-id', node + self.again,
                   '--data-dir', self.dir / node / 'data', '--cache-dir', self.dir / node / 'cache',
                   '--listen', f'127.0.0.1:{self.port[node]}', '--advertise', f'http://127.0.0.1:{self.port[node]}',
                   '--cluster-listen', f'127.0.0.1:{self.cluster_port[node]}',
                   '--cluster-advertise', f'https://127.0.0.1:{self.cluster_port[node]}',
                   '--metrics-listen', f'127.0.0.1:{self.metrics_port[node]}',
                   '--idle-timeout-secs', IDLE_SECS, '--secrets-key', self.args.secrets_key]
        with open(self.log(node), 'ab') as log:
            log.write(f'=== start {side}\n'.encode())
            log.flush()
            self.child[node] = subprocess.Popen(
                [str(c) for c in command], stdout=log, stderr=log, stdin=subprocess.DEVNULL,
                env={**self.args.env, 'AWS_ENDPOINT': f'http://127.0.0.1:{self.proxy[node].server_address[1]}'})
        self.side[node] = side

    def check(self, what, held, more=''):
        return check(f'{self.app}: {what}', held, more)

    # -- requests
    def ask(self, method, node, path, body=b'', secs=60):
        """The answer to a request, sent again while a node is on its way (503)."""
        end = time.monotonic() + secs
        while True:
            connection = http.client.HTTPConnection('127.0.0.1', self.port[node], timeout=30)
            try:
                connection.request(method, path, body or None)
                answer = connection.getresponse()
                status, text = answer.status, answer.read()
            except (OSError, http.client.HTTPException) as error:
                status, text = 0, type(error).__name__.encode()
            finally:
                connection.close()
            if status not in (0, 502, 503) or time.monotonic() > end:
                return status, text.decode(errors='replace').rstrip('\n')
            time.sleep(0.4)

    def must(self, method, node, path, body=b''):
        status, text = self.ask(method, node, path, body)
        if status != 200:
            raise Stop(f'{method} {path} through {self.label(node)}: {status} {text[:200]}')
        return text

    # -- the app
    def deploy(self, side, config, more=()):
        """The same components, and a configuration that says who deployed."""
        a = self.args
        path = self.dir / 'config'
        path.write_text(f'MV_CONFIG={config}\n')
        actors = [('strict', a.ledger), ('batch', a.ledger), ('t', a.test_actor), ('fast', a.test_actor), ('files', a.blob_actor)]
        actors += [(name, a.ledger) for name in self.classes if name in ('held', 'gated')]
        words = [w for name, wasm in actors for w in ('--actor', f'{name}={wasm}', '--access', f'{name}=open')]
        words += ['--writes', 'batch=batched', '--writes', 'fast=batched', '--config', f't={path}']
        if self.held:
            words += ['--writes', 'held=peer-held', '--writes', 'pusher=batched', '--front', a.front, '--access', 'pusher=open']
            for name in ('room', 'pusher', 'edge', 'directory', 'relay'):
                words += ['--actor', f'{name}={a.room}']
                words += ['--access', f'{name}=internal'] if name != 'pusher' else []
        if 'gated' in self.classes:
            words += ['--writes', 'gated=gated']
        self.cli(side, 'deploy', '--no-project', '--app', self.app, *words, *more)
        self.config = config

    def secret(self, side, name, value):
        done = subprocess.run([str(w) for w in (self.binary[side], 'secrets', 'set', '--app', self.app, '--bucket',
                               self.args.bucket, '--key', self.args.secrets_key, '--class', 't', name)],
                              input=f'{value}\n', capture_output=True, text=True, env=self.args.env, timeout=60, check=False)
        if done.returncode:
            raise Stop(f'secrets set by the {self.labels[side]} CLI: {(done.stdout + done.stderr)[-300:]}')
        self.secrets[name] = value

    def once(self, actor):
        """One write of an actor that nobody touches after it."""
        op = f'{actor.replace("/", ".")}-only'
        self.load.line('sent', actor, op)
        self.load.line('ack', actor, op, self.must('POST', self.nodes[0], f'/actor/{actor}/op?id={op}'))

    # -- one round of writes, and all that was ever written read back
    def write_all(self, phase, side):
        nodes = self.nodes
        say('STEP', f'{self.app}: {phase} writes')
        for i, name in enumerate(self.classes):
            for k in range(PER_CLASS):
                actor = f'{name}/{k}'
                if actor not in self.writers:
                    turn = (i + k) % len(nodes)
                    self.write(actor, nodes[turn:] + nodes[:turn])
        self.load_goes(True)
        for name in self.classes:
            for k in range(6):
                actor = f'{name}/asleep-{phase}-{k}'
                self.once(actor)
                self.asleep.append(actor)
        for i, node in enumerate(nodes):
            for n in range(3):
                for kept, path in ((self.durable, f't/c{i}/durable'), (self.plain, f'fast/c{i}/plain')):
                    before = kept.get(f'c{i}', 0)
                    kept[f'c{i}'] = int(self.must('POST', node, f'/actor/{path}'))
                    if kept[f'c{i}'] != before + 1:
                        self.check(f'{path}: the write after {before} is number {before + 1}', False, kept[f'c{i}'])
        actor = f'gone-{phase}'
        self.must('POST', nodes[-1], f'/actor/t/{actor}/durable')
        self.must('POST', nodes[-1], f'/actor/t/{actor}/delete-durable')
        self.gone.append(actor)
        # Files: a small one, one in parts, one written over by each version, one removed.
        self.file(phase, 'small', f'written by {phase}'.encode())
        self.file(phase, 'shared', f'last by {phase}'.encode(), 'shared')
        self.must('POST', nodes[-1], f'/actor/files/f/stream/{phase}/big?n={BIG}')
        self.files[f'{phase}/big'] = None
        self.must('PUT', nodes[0], f'/actor/files/f/b/{phase}/removed', b'x')
        self.must('DELETE', nodes[-1], f'/actor/files/f/b/{phase}/removed')
        self.secret(side, f'MV_{re.sub("[^a-z]", "", phase).upper()}', f'secret of {phase}')
        self.deploy(side, phase)
        if self.held:
            for n in range(5):
                got = int(self.must('GET', nodes[n % len(nodes)], f'/r6/publish?room=quiet&id={phase}-{n}'))
                if got != self.published + 1:
                    self.check(f'room: publish {phase}-{n} is number {self.published + 1}', False, got)
                self.published = got
        if self.held:
            left = []

            def named():
                left[:] = [a for a in self.writers if a.startswith('held/') and not self.record(a)['witness']]
                return not left
            self.check('the record of each `peer-held` actor names a witness', until(named, 30, 1), left)
        self.alarm(f'al-{phase}-now', 1)
        self.alarm(f'al-{phase}-late', LATE)
        say('NOTE', f'{self.app}: {len(self.load.copy()[1])} ledger writes acknowledged so far')

    def file(self, phase, name, body, key=None):
        key = key or f'{phase}/{name}'
        self.must('PUT', self.nodes[0], f'/actor/files/f/b/{key}', body)
        self.files[key] = body.decode()

    def alarm(self, actor, ms):
        """Set, and flushed: it is in the bucket once this returns, also if the node is killed."""
        got = self.must('POST', self.nodes[-1], f'/actor/t/{actor}/flush?alarm={ms}')
        if not got.startswith('ok:'):
            raise Stop(f'{actor} is not set: {got}')
        self.alarms[actor] = int(time.time() * 1000) + ms

    def load_goes(self, on):
        """Pauses the load between two writes, or lets it go on."""
        if on:
            for writer in self.writers.values():
                writer.going.set()
        elif not all([w.pause() for w in self.writers.values()]):
            raise Stop('a write of the load does not end')

    def read_everything(self, phase):
        say('STEP', f'{self.app}: {phase} reads everything')
        who = ', '.join(self.label(n) for n in self.nodes)
        if not until(lambda: all(self.load.acknowledged(a, self.since) for a in self.writers), 90):
            stuck = [a for a in self.writers if not self.load.acknowledged(a, self.since)]
            raise Stop(f'no write of {stuck} is acknowledged within 90 s of the start of {who}')
        self.load_goes(False)
        sent, acked = self.load.copy()
        # A few of those that sleep since they were written; the rest stay asleep.
        woken = {a for a in self.asleep if int(a.rsplit('-', 1)[1]) == self.reads or self.reads < 0}
        actors = sorted(set(self.writers) | woken)
        sent = {op: a for op, a in sent.items() if a in actors}
        acked = {op: v for op, v in acked.items() if v[0] in actors}
        for where, exports in HELD.read_all(self, actors).items():
            wrong = judge(sent, acked, exports)
            self.check(f'{where}: all {len(acked)} acknowledged writes of {len(actors)} actors ({", ".join(self.classes)}) are there, each once '
                  f'({len(woken)} of them asleep since)', not wrong, wrong)
        self.load_goes(True)
        self.reads += 1
        for kind, path, want in (('durable', 't/{}/durable', self.durable), ('batched plain', 'fast/{}/plain', self.plain)):
            read = {(a, n): self.ask('GET', n, '/actor/' + path.format(a))[1] for a in want for n in self.nodes}
            wrong = counters_wrong(want, read)
            self.check(f'{kind} counters through each of {who}: {want}', not wrong, wrong)
        read = {a: self.ask('GET', self.nodes[0], f'/actor/t/{a}/durable') for a in self.gone}
        self.check(f'{len(self.gone)} deleted actors hold nothing', all(v == (200, '0') for v in read.values()), read)
        for node in self.nodes:
            wrong = {}
            for key, body in self.files.items():
                if body is None:
                    got, want = self.ask('GET', node, f'/actor/files/f/stream/{key}'), (200, summed(BIG))
                else:
                    got, want = self.ask('GET', node, f'/actor/files/f/b/{key}'), (200, body)
                if got != want:
                    wrong[key] = got
            listed = self.ask('GET', node, '/actor/files/f/list')[1].split('\n')
            names = sorted(line.split(' ')[0] for line in listed if line and not line.startswith('next='))
            self.check(f'{len(self.files)} files through {self.label(node)}, and no other', not wrong and names == sorted(self.files),
                  f'{wrong}, listed {names}')
            env = {**self.secrets, 'MV_CONFIG': self.config}
            said = {}

            def same(node=node, env=env, said=said):
                said.update({k: self.ask('GET', node, f'/actor/t/env-{node}/env?name={k}')[1] for k in env})
                return said == {k: f'{v} wasi=unset' for k, v in env.items()}
            self.check(f'{len(self.secrets)} secrets and the last configuration through {self.label(node)}', until(same, 40, 1), said)
        self.read_alarms(phase)
        if self.held:
            self.read_room(phase)
        for side in dict.fromkeys(['new', 'old', *self.side.values()]):
            _, text = self.cli(side, 'cluster', 'status', ok=False)
            rows = {r[0]: r for r in map(str.split, text.splitlines()) if len(r) > 3 and r[1] == 'yes'}
            good = all(n in rows and rows[n][3] == 'serving' for n in self.nodes)
            self.check(f'`cluster status` of the {self.labels[side]} CLI shows {who} serving', good, text[-600:])

    def read_alarms(self, phase):
        now = time.time() * 1000
        due = [a for a, at in self.alarms.items() if at < now]
        read = {}

        def ran():
            for a in due:
                read[a] = tuple(self.ask('GET', self.nodes[0], f'/actor/t/{a}/{what}')[1] for what in ('fired', 'attempts'))
            return not alarms_wrong(read)
        self.check(f'{len(due)} alarms due so far ran once each ({sum(a in self.down for a in due)} fell due while no node ran)',
              until(ran, 60, 1), alarms_wrong(read))
        early = [a for a in self.alarms if a not in due]
        read = {a: self.ask('GET', self.nodes[0], f'/actor/t/{a}/fired')[1] for a in early}
        late = {a for a in early if self.alarms[a] < time.time() * 1000}
        self.check(f'{len(early)} alarms are still to come', all(v == '0' for a, v in read.items() if a not in late), read)

    def read_room(self, phase):
        """The room's own history, by the clients that a browser would be."""
        # Those of the first version stay for good, and one more set, new in each: the test
        # room is small.
        for _, _, child in self.clients[1:]:
            child.terminate()
        del self.clients[1:]
        out = self.dir / f'clients-{phase}'
        out.mkdir()
        self.clients.append((phase, out, subprocess.Popen(
            ['node', str(pathlib.Path(__file__).with_name('room-clients.mjs')), str(out), 'quiet', '1',
             *(str(self.port[n]) for n in self.nodes)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)))
        want, left = set(range(1, self.published + 1)), {}

        def full():
            for since, path, _ in self.clients:
                states = [json.loads(p.read_text()) for p in path.glob('*.json')]
                left[since] = 'no client' if len(states) < len(self.nodes) else sorted(set().union(*(want - set(s['have']) for s in states)))
            return not any(left.values())
        good = until(full, 60, 1)
        self.check(f'room: every client, since {", ".join(p for p, _, _ in self.clients)}, holds 1 to {self.published}', good, left)
        database = self.dir / 'room.db'
        database.unlink(missing_ok=True)
        self.cli('new', 'actor', 'export', self.app, 'room/quiet', '--output', database)
        with sqlite3.connect(f'file:{database}?mode=ro&immutable=1', uri=True) as db:
            tables = [t for t, in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
            say('NOTE', f'room/quiet in the bucket: ' + ', '.join(f'{t} {db.execute(f"SELECT count(*) FROM {t}").fetchone()[0]}' for t in tables))

    # -- all nodes at once
    reads, since = 0, 0.0

    def start_all(self, side):
        self.since = time.time()
        for node in self.nodes:
            self.start(node, side)
        for node in self.nodes:
            self.ready(node, 120)
        say('PASS', f'{self.app}: every node of {self.labels[side]} is ready {time.time() - self.since:.0f} s after its start')

    def stop_all(self, phase, how=signal.SIGTERM):
        actor = f'al-{phase}-down'
        self.alarm(actor, AWAY)
        # The flush reply can lag the time at which the actor set its alarm.
        due = self.must('GET', self.nodes[-1], f'/actor/t/{actor}/alarm')
        if not due.isdecimal():
            raise Stop(f'{actor} is no longer armed')
        self.alarms[actor] = int(due)
        begun = time.time()
        if how == signal.SIGTERM:
            for node in self.nodes:
                self.child[node].send_signal(how)
            for node in self.nodes:
                self.end(node, how)
        else:
            self.kill_all(phase)
        took = time.time() - begun
        left = self.alarms[actor] / 1000 - time.time()
        if self.check(f'{actor} was still pending when the last node stopped', left > 0):
            self.down.append(actor)
        say('NOTE', f'{self.app}: every node gone {took:.0f} s after it was asked')
        time.sleep(max(0, left) + 1)

    def kill_all(self, phase):
        """Every node at once, with writes that only a witness holds: no upload of a
        history has reached the bucket for a second."""
        since, passed = time.time(), sum(p.passed for p in self.proxy.values())
        for proxy in self.proxy.values():
            proxy.holding = True
        time.sleep(1.5)
        tail = {a: len(self.load.acknowledged(a, since)) for a in self.writers}
        for node in self.nodes:
            self.child[node].kill()
        for node in self.nodes:
            self.child[node].wait()
        if not until(lambda: not any(p.kept for p in self.proxy.values()), 20):
            raise Stop('an upload of a killed node is still kept back')
        for proxy in self.proxy.values():
            proxy.holding = False
        held = {a: n for a, n in tail.items() if a.startswith('held/')}
        if held:
            self.check(f'every node killed with writes that a witness alone holds: {held}', all(held.values()), tail)
        say('NOTE', f'{sum(p.passed for p in self.proxy.values()) - passed} uploads were sent on just before')

    def stop_race(self):
        for node in self.nodes:
            self.end(node, signal.SIGTERM)

    def end_all(self):
        for _, _, child in self.clients:
            child.terminate()
        HELD.Cluster.end_all(self)


# ------------------------------------------------------------------ the run
def make(app):
    """Before any node: how the app keeps its records, and its first deploy."""
    old, words = app.labels['old'], ['--app', app.app]
    say('STEP', f'{app.app}: made by {old}')
    if app.held:
        app.cli('old', 'app', 'format', *words, '--enable')
    encrypt = []
    if not app.held and app.args.seal:
        copy = app.dir / 'copy.key'
        copy.write_bytes(pathlib.Path(app.args.secrets_key).read_bytes())
        copy.chmod(0o600)
        app.sealed, app.key = True, ['--secrets-key', app.args.secrets_key]
        encrypt = [*app.key, '--encrypt', '--key-is-backed-up', copy]
    app.deploy('old', 'first', encrypt)
    app.secret('old', 'MV_FIRST', 'before the first node')
    say('NOTE', f'{app.app}: ' + app.cli('old', 'app', 'format', *words)[1].splitlines()[0]
        + ('; encrypted from the start' if app.sealed else ''))


def backup(app, side, name):
    archive, before = f'{app.args.bucket}-archive/{name}', app.load.copy()
    code, text = app.cli_at(side, 'backup', 'create', '--bucket', app.args.bucket, '--to', archive, '--app', app.app)
    check(f'`backup create` of the {app.labels[side]} CLI', code == 0, text[-500:])
    return archive, before


def at(app, side, *words):
    """A command with all its words given."""
    done = subprocess.run([str(w) for w in (app.binary[side], *words, *app.key)], capture_output=True, text=True,
                          env=app.args.env, timeout=300, stdin=subprocess.DEVNULL, check=False)
    return done.returncode, (done.stdout + done.stderr).strip()


App.cli_at = at


def restored(app, archive, then):
    """The backup, made by the old release while it was written to, under another prefix:
    what was acknowledged before it began is there, once."""
    sent, acked = then
    target = f'{app.args.bucket}-restored-{app.nodes}'
    if app.held or 'gated' in app.classes:
        # A restore makes an app that records heads only under a floor of its own version, and
        # both `peer-held` and `gated` need them.
        app.cli_at('new', 'app', 'format', '--app', app.app, '--bucket', target, '--enable')
    code, text = app.cli_at('new', 'backup', 'restore', '--from', archive, '--app', app.app, '--bucket', target)
    if not check(f'{app.app}: the backup of {app.labels["old"]} is restored by the new CLI', code == 0, text[-600:]):
        return
    exports = {}
    for actor in sorted({a for a, _ in acked.values()}):
        database = app.dir / 'restored.db'
        database.unlink(missing_ok=True)
        code, text = app.cli_at('new', 'actor', 'export', app.app, actor, '--output', database, '--bucket', target)
        if code:
            check(f'{actor} is in the restored app', False, text[-300:])
            continue
        with sqlite3.connect(f'file:{database}?mode=ro&immutable=1', uri=True) as db:
            exports[actor] = db.execute('SELECT seq, id FROM ops ORDER BY seq').fetchall()
    sent = {**sent, **app.load.copy()[0]}
    wrong = judge(sent, acked, exports)
    check(f'{app.app}: the restored app has all {len(acked)} writes from before the backup, each once', not wrong, wrong)


def objects(apps):
    """What a refused start may not change: every object of the apps but the nodes' own."""
    args = apps[0].args
    bucket, _, prefix = args.bucket.removeprefix('s3://').partition('/')
    store, found = FILES.Store(args.endpoint, bucket), {}
    for app in apps:
        for root in ('state', 'apps', 'formats'):
            found.update(store.list(f'{prefix}/{root}/{app.app}/'))
    return found


def refused(apps, text, side='new'):
    say('STEP', f'{apps[0].labels[side]} does not start')
    before = objects(apps)
    for app in apps:
        marks = {n: app.log(n).stat().st_size for n in app.nodes}
        for node in app.nodes:
            app.start(node, side)
        for node in app.nodes:
            def said(node=node, app=app, marks=marks):
                return re.sub(r'\x1b\[[0-9;]*m', '', app.log(node).read_bytes()[marks[node]:].decode(errors='replace'))
            found = until(lambda said=said: text in said(), 90)
            errors = [line.split(' ERROR ', 1)[1] for line in said().splitlines() if ' ERROR ' in line]
            check(f'{app.label(node)} refuses, and gives no other reason', found and all(text in e for e in errors), errors or said()[-800:])
            say('NOTE', f'it says: {errors[0] if errors else "nothing"}')
            try:
                answer = app.get(app.port[node], '/_wasmkeep/ready')
            except OSError as error:
                answer = (0, str(error))
            check(f'{app.label(node)} is not ready', answer[0] != 200, answer)
        for node in app.nodes:
            app.end(node, signal.SIGTERM)
        code, words = app.cli('new', 'cluster', 'upgrade', 'status', '--app', app.app, ok=False)
        say('NOTE', f'`cluster upgrade status` of the new CLI: exit {code}: {words[-700:]}')
    after = objects(apps)
    changed = sorted(k for k in before.keys() | after.keys() if before.get(k) != after.get(k))
    check(f'none of {len(before)} objects changed', not changed, changed)


# What a node says that finds the other one, or its floor. Another reason is another fault.
BESIDE, RAISED = 'runs only beside', 'older than the floor'
RUNS, GAVE_WAY = 'nodes of another version run', 'upgrade floor is now'
# What a node says that raised the floor.
RAISES = "raised this app's upgrade floor"


def asks_for_the_floor(label):
    """Whether a node of this release reads the floor before it runs an actor: from 0.28 on (ADR 0068).
    One that serves, and finds the floor raised since its start, then runs none. An older one goes on."""
    major, minor = map(int, label.split('.')[:2])
    return (major, minor) >= (0, 28)


def race_state(app, says):
    state = {n: says(app, n) for n in app.nodes}
    if all(answer == 'serves' for answer in state.values()):
        raise Stop(f'{app.app}: both nodes serve')
    return state


def race(args):
    """An old node (e) and one of this checkout (f) that start together, each time in an app of
    its own. The old one lists the nodes, writes its lease, then reads the floor: the orders
    that matter are made with the proxies, which hold a write back."""
    def step(name, what):
        app = App(args, f'mv/race-{name}', 'ef', False, f'race-{name}')
        # Every app is under one prefix, and so are the leases: other ids.
        app.again = f'-{name}'
        args.apps.append(app)
        make(app)
        say('STEP', f'{app.app}: {what}')
        return app

    def ready(app, node):
        try:
            return app.get(app.port[node], '/_wasmkeep/ready')[0] == 200
        except OSError:
            return False

    def says(app, node):
        """`serves`, or why the node stopped, or nothing yet."""
        if ready(app, node):
            return 'serves'
        text = re.sub(r'\x1b\[[0-9;]*m', '', app.log(node).read_text(errors='replace'))
        return text.rsplit(' ERROR ', 1)[1].splitlines()[0] if ' ERROR ' in text else ''

    def met(what, true, secs=60):
        if not until(true, secs, 0.05):
            raise Stop(f'{what}: not within {secs} s')

    def serves(app, node):
        check(f'{app.app}: {app.label(node)} serves', until(lambda: says(app, node) == 'serves', 60), says(app, node))

    def stops(app, node, *reasons):
        met(f'{app.app}: {app.label(node)} says why it stops', lambda: says(app, node) not in ('', 'serves'))
        why = says(app, node)
        check(f'{app.app}: {app.label(node)} stops, and says why: {why[:150]}', any(r in why for r in reasons), why)
        check(f'{app.app}: {app.label(node)} is not ready', not ready(app, node))

    def write(app, node, count):
        got = app.must('POST', node, '/actor/t/race/durable')
        check(f'{app.app}: write {count} is there once', got == str(count), got)

    bucket, _, prefix = args.bucket.removeprefix('s3://').partition('/')

    def alone(app, node):
        """The writes there once `node`, the only one that serves, was asked for one. Where the other
        node raised the floor before it gave way, an old one may say no, for that reason alone."""
        raised = RAISES in app.log('f').read_text(errors='replace')
        if node == 'f' or not raised or not asks_for_the_floor(args.old_label):
            write(app, node, 1)
            return 1
        status, text = app.ask('POST', node, '/actor/t/race/durable', secs=3)
        check(f'{app.app}: {app.label(node)} runs no actor over the raised floor', status == 503, (status, text[:200]))
        failed = [line for line in app.log(node).read_text(errors='replace').splitlines() if 'restore failed' in line]
        check(f'{app.app}: {app.label(node)} says why', failed and all(RAISED in line for line in failed), failed[-3:])
        return 0

    def then_new(app, there):
        """What the upgrade guide says to do after this: stop both, start the new version."""
        app.stop_race()
        app.start('f', 'new')
        serves(app, 'f')
        write(app, 'f', there + 1)

    def lease(app, node):
        return FILES.Store(args.endpoint, bucket).list(f'{prefix}/nodes/{node + app.again}')

    app = step('late', "the old node's lease gets through long after the new one serves")
    app.proxy['e'].shut = ('/nodes/',)
    app.start('e', 'old')
    # Both look for other nodes some 15 s after their start. The old one must be done with that
    # before the new one's lease is there: started together, it could come second and refuse.
    time.sleep(3)
    app.start('f', 'new')
    met('the old node has listed, and writes its lease', lambda: app.proxy['e'].kept)
    serves(app, 'f')
    write(app, 'f', 1)
    time.sleep(20)
    check(f'{app.app}: the old node still tries', app.proxy['e'].kept > 0 and not says(app, 'e'), says(app, 'e'))
    app.proxy['e'].shut = ()
    stops(app, 'e', RAISED)
    write(app, 'f', 2)
    app.stop_race()

    app = step('first', 'the old node reads the floor right before the new one raises it')
    app.proxy['e'].shut, app.proxy['f'].shut = ('/nodes/',), ('/floor',)
    app.start('e', 'old')
    met('the old node has listed, and writes its lease', lambda: app.proxy['e'].kept)
    app.start('f', 'new')
    met('the new node has listed, and raises the floor', lambda: app.proxy['f'].kept)
    app.proxy['e'].shut = ()
    serves(app, 'e')
    app.proxy['f'].shut = ()
    stops(app, 'f', GAVE_WAY)
    then_new(app, alone(app, 'e'))
    app.stop_race()

    app = step('unseen', 'the new node serves, and its lease is not renewed while the old one starts')
    app.start('f', 'new')
    serves(app, 'f')
    write(app, 'f', 1)
    app.proxy['f'].shut = ('/nodes/',)
    time.sleep(12)
    app.start('e', 'old')
    stops(app, 'e', RAISED)
    app.proxy['f'].shut = ()
    check(f'{app.app}: the old node wrote no lease', not lease(app, 'e'), lease(app, 'e'))
    write(app, 'f', 2)
    app.stop_race()

    for turn, wait in enumerate((-0.05, 0, 0.05)):
        app = step(f'free-{turn}', f'nothing held back, the new node {wait:+} s after the old one')
        order = [('e', 'old'), ('f', 'new')]
        for i, (node, side) in enumerate(order if wait >= 0 else order[::-1]):
            app.start(node, side)
            if i == 0:
                time.sleep(abs(wait))
        met('both nodes serve or stop', lambda app=app: all(race_state(app, says).values()), 90)
        end = time.monotonic() + 3
        while True:
            state = race_state(app, says)
            if time.monotonic() >= end:
                break
            time.sleep(0.05)
        served = [n for n in app.nodes if state[n] == 'serves']
        say('PASS', f'{app.app}: not both serve ({", ".join(map(app.label, served)) or "none"})')
        for node, reasons in (('e', (BESIDE, RAISED)), ('f', (BESIDE, RUNS, GAVE_WAY))):
            if node not in served:
                stops(app, node, *reasons)
        there = sum(alone(app, node) for node in served)
        if 'f' not in served:
            then_new(app, there)
        app.stop_race()


def each(apps, do):
    """`do` for both apps at once: they share nothing but the bucket."""
    failed = []

    def one(app):
        try:
            do(app)
        except Stop as why:
            failed.append(f'{app.app}: {why}')
        except Exception as why:  # a thread that dies says nothing to the run
            failed.append(f'{app.app}: {type(why).__name__}: {why}')
    threads = [threading.Thread(target=one, args=(a,)) for a in apps]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if failed:
        raise Stop('; '.join(failed))


def run(args, apps):
    kept = {}
    if 'gated' not in apps[0].classes:
        say('NOTE', f'stopped upgrade from {args.old_label}: no gated class before 0.31')
    if args.race:
        race(args)
    for app in apps:
        make(app)

    def first(app):
        app.start_all('old')
        app.write_all('old', 'old')
        app.read_everything('old')
        kept[app.app] = backup(app, 'old', app.nodes)
        app.stop_all('old', signal.SIGKILL if args.kill else signal.SIGTERM)

    def turn(phase, side):
        def go(app):
            app.start_all(side)
            app.read_everything(phase)
            app.write_all(phase, side)
            app.stop_all(phase)
        return go

    each(apps, first)
    if args.refused:
        refused(apps, args.refused)
        each(apps, turn('old-again', 'old'))
        return
    if args.lose_disk:
        shutil.rmtree(apps[0].dir / 'c' / 'data')
        shutil.rmtree(apps[0].dir / 'c' / 'cache')
        say('NOTE', 'node c has lost its data directory')
    if args.kill:
        # Three nodes that did not say that they stopped; a single one takes its own place.
        refused(apps[:1], 'wasmkeep cluster fence')
        for node in apps[0].nodes:
            apps[0].cli('new', 'cluster', 'fence', node)
        time.sleep(16)
    if args.through:
        each(apps, turn('through', 'through'))
    each(apps, turn('new', 'new'))
    if args.shut_out:
        refused(apps, RAISED, 'old')
    if args.previous:
        each(apps, turn('back', 'previous'))
        each(apps, turn('new-again', 'new'))
    say('STEP', 'finalize, with every node stopped')
    for app in apps:
        code, text = app.cli('new', 'cluster', 'upgrade', 'finalize', '--app', app.app, '--yes', ok=False)
        check(f'{app.app}: `cluster upgrade finalize`', code == 0, text[-400:])
    each(apps, turn('finalized', 'new'))
    # Every alarm but the last phase's is due by now or waited for, and every actor woken.
    for app in apps:
        app.reads = -1
        time.sleep(max(0, max(app.alarms.values()) / 1000 - time.time()))
    each(apps, lambda app: (app.start_all('new'), app.read_everything('last')))
    for app in apps:
        code, text = app.cli('new', 'cluster', 'verify', '--app', app.app, *app.key, ok=False)
        check(f'{app.app}: `cluster verify`', code == 0, text[-600:])
        restored(app, *kept[app.app])
        say('NOTE', f'{app.app}: {len(app.load.copy()[0])} writes sent, {len(app.load.copy()[1])} acknowledged; sent again: '
            + (', '.join(f'{k} x{v}' for k, v in sorted(app.load.errors.items())) or 'none'))


def main():
    p = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    for name in ('old', 'old-label', 'new', 'endpoint', 'secrets-key'):
        p.add_argument(f'--{name}', required=True)
    for name in ('ledger', 'test-actor', 'blob-actor', 'room', 'front'):
        p.add_argument(f'--{name}', required=True, help='a guest, built')
    p.add_argument('--bucket', required=True, help='s3://BUCKET/PREFIX, nothing under it yet')
    p.add_argument('--port-base', type=int, required=True, help='BASE + 1 to 6, 11 to 16 and 21 to 26')
    p.add_argument('--dir', required=True, type=pathlib.Path)
    p.add_argument('--through')
    p.add_argument('--through-label', default='')
    p.add_argument('--previous')
    p.add_argument('--previous-label', default='')
    p.add_argument('--refused')
    for name in ('shut-out', 'kill', 'lose-disk', 'seal', 'race'):
        p.add_argument(f'--{name}', action='store_true')
    args = p.parse_args()
    args.env = {k: v for k, v in os.environ.items() if k != 'AWS_ENDPOINT'} | {'AWS_ENDPOINT': args.endpoint}
    apps = [App(args, 'mv/stopped', 'abc', True), App(args, 'mv/alone', 'd', False)]
    args.apps = every = [*apps]

    def leave(*_):
        for app in every:
            app.end_all()
        os._exit(143)
    signal.signal(signal.SIGTERM, leave)
    signal.signal(signal.SIGINT, leave)
    try:
        run(args, apps)
    except Stop as why:
        say('FAIL', f'the phase stopped: {why}')
    finally:
        for app in every:
            app.end_all()
    say('END')


if __name__ == '__main__':
    sys.exit(main())
