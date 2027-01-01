"""Writes held by a peer (ADR 0046), through a rolling upgrade: a phase of
scripts/mixed-version.sh, which gives it both binaries and the S3 server.

Three nodes of its own, a, b and c, serve one app whose class is
`writes = "peer-held"`, under a small load that never stops: each write has an
id, sent again until it is acknowledged (bench/ledger). They start on the old
release and are drained, stopped and replaced one at a time. In between, one
owner is killed (SIGKILL) while writes it acknowledged are on its witness alone:

- with a on the new release: b, an old owner. For some actors its witness is a
  (new), and c (old) takes them over: it reads what an old node wrote from a new
  node's store. For others the witness is c (old), and a (new) takes over;
- with a and b on the new release: a, a new owner. The same, with c (old) as the
  witness and b (new) taking over, and with b (new) as the witness and c (old)
  taking over.

None of that is left to luck. The witness follows from the actor's name, so
actors are made until each case has two, and their records are read to say so.
Each node reaches the bucket through a proxy of this process. Before a kill the
owner's proxy keeps back every write of actors' history, so what is acknowledged
from then on is on the witness only; it is never sent on. The one who takes over
is the only node those actors are asked through.

A node reads the history of an actor it is asked for while the actor's owner is
only suspected dead (ADR 0007, amendment of 2026-12-24). The proxy of the node that
takes over sees those reads: before it seals the witness it can have read nothing
else. A node that has `wasmkeep_early_objects_total` must have made them, for each
actor, and have used some; one of a release without it must have made none.

At the end every acknowledged write must be there once, asked through each node
and read from the bucket alone (bench/ledger_check.py). Then the check is shown to
fail: one more owner is killed the same way, and its actor's tail is given up
(`actor accept-loss`). The check must miss exactly the writes that were in it.

Prints lines that mixed-version.sh counts: `STEP name`, `PASS ...`, `FAIL ...`,
`NOTE ...`, and `END` last. Standard library only.
"""
import argparse
import datetime
import http.client
import json
import pathlib
import re
import runpy
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
LEDGER = runpy.run_path(str(ROOT / 'bench/ledger_check.py'))
APP, CLASS = 'mv/held', 'ledger'
STEADY = 9        # actors written to through every node, from start to end
RATE = 4.0        # writes a second of each actor
PER_CASE = 2      # actors of each case of a kill
LEAST_TAIL = 3    # writes that must be on the witness alone, for each of them
SETUPS = 5        # tries to get them there before the owner is killed


def say(kind, text=''):
    print(f'{kind} {text}'.rstrip().replace('\n', ' '), flush=True)


class Stop(Exception):
    """The phase cannot go on. What went wrong was said."""


# ------------------------------------------------------------------ pure parts
def full(actor):
    """`CLASS/NAME`: a bare name is of the class of this phase."""
    return actor if '/' in actor else f'{CLASS}/{actor}'


def record_of(body):
    """An ownership record as {holder, generation, witness}, `None` for what it
    does not name (crates/wasmkeep-cluster/src/recorded_head.rs)."""
    lines = body.splitlines()
    if len(lines) < 3 or not lines[0].startswith('wasmkeep-owner '):
        return {'holder': None, 'generation': None, 'witness': None}
    named = [line.split()[1] for line in lines[3:] if line.startswith('witness ') and len(line.split()) > 1]
    holder = (lines[1].split() or ['-'])[0]
    return {'holder': None if holder == '-' else holder, 'generation': int(lines[2].split()[0]),
            'witness': named[0] if named and named[0] != '-' else None}


def sealed(log, actor):
    """The takeovers of `actor` that read a tail from a witness, in a node's
    log: [(witness, segments, when)], the time in Unix seconds."""
    found = []
    for line in log.splitlines():
        if "sealed the actor's tail on its witness" in line and re.search(rf'[/"= ]{re.escape(actor)}["\s]', line):
            witness, segments = re.search(r'witness="?([\w-]+)', line), re.search(r'segments="?(\d+)', line)
            if witness and segments:
                when = datetime.datetime.fromisoformat(line.split()[0]).timestamp()
                found.append((witness[1], int(segments[1]), when))
    return found


def read_between(reads, actor, start, end):
    """How many objects of `actor`'s history are in `reads` ([(when, path)], what
    a proxy sent on) after `start` and before `end`."""
    return sum(1 for when, path in reads if start < when < end and f'/actors/{CLASS}/{actor}/' in path)


def missing(sent, acked, exports):
    """The acknowledged ids that `exports` lacks, and whether anything else is
    wrong in it (a write there twice, one never sent, a number skipped)."""
    present = {(actor, op) for actor, rows in exports.items() for _, op in rows}
    lost = {op for op, (actor, _) in acked.items() if (actor, op) not in present}
    summary, _ = LEDGER['check'](sent, acked, exports)
    other = {k: summary[k] for k in ('acknowledged_wrong_seq', 'present_never_sent', 'duplicates', 'sequence_holes') if summary[k]}
    return lost, other


# ------------------------------------------------------------------ the bucket, through a proxy a node
class Proxy(ThreadingHTTPServer):
    """What a node calls its S3 endpoint. While `holding`, a write of an actor's
    history is kept back until its sender is gone, and then dropped. So is one of a key
    with a part of `shut` in it."""
    daemon_threads = True

    def __init__(self, upstream):
        self.upstream, self.holding, self.shut = upstream, False, ()
        self.lock, self.kept, self.dropped, self.passed = threading.Lock(), 0, 0, 0
        self.reads = []  # of actors' history: (when, path)
        super().__init__(('127.0.0.1', 0), Pass)
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def handle_error(self, request, client_address):
        pass  # a node that was killed


class Pass(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def body(self):
        if self.headers.get('Transfer-Encoding', '').lower() != 'chunked':
            return self.rfile.read(int(self.headers.get('Content-Length', 0)))
        parts = []
        while size := int(self.rfile.readline().split(b';')[0], 16):
            parts.append(self.rfile.read(size))
            self.rfile.read(2)
        while self.rfile.readline() not in (b'\r\n', b''):
            pass
        return b''.join(parts)

    def kept_back(self, held):
        """Waits while `held()` for the sender to go away. True if it did: nothing is sent on."""
        proxy = self.server
        with proxy.lock:
            proxy.kept += 1
        try:
            while held():
                if select.select([self.connection], [], [], 0.05)[0]:
                    try:
                        gone = not self.connection.recv(1, socket.MSG_PEEK)
                    except OSError:
                        gone = True
                    if gone:
                        with proxy.lock:
                            proxy.dropped += 1
                        return True
                    time.sleep(0.05)
            return False
        finally:
            with proxy.lock:
                proxy.kept -= 1

    def forward(self):
        proxy = self.server
        body = self.body()
        def shut():
            return self.command == 'PUT' and any(part in urllib.parse.unquote(self.path) for part in proxy.shut)
        if shut() and self.kept_back(shut):
            self.close_connection = True
            return
        if self.command == 'PUT' and '/actors/' in urllib.parse.unquote(self.path):
            if proxy.holding and self.kept_back(lambda: proxy.holding):
                self.close_connection = True
                return
            with proxy.lock:
                proxy.passed += 1
        path = urllib.parse.unquote(self.path)
        if self.command == 'GET' and '/actors/' in path.partition('?')[0]:
            with proxy.lock:
                proxy.reads.append((time.time(), path))
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ('transfer-encoding', 'connection', 'content-length')}
        headers['Content-Length'] = str(len(body))
        upstream = http.client.HTTPConnection(*proxy.upstream, timeout=30)
        try:
            upstream.request(self.command, self.path, body, headers)
            answer = upstream.getresponse()
            data = answer.read()
            self.send_response(answer.status)
            for name, value in answer.getheaders():
                if name.lower() not in ('transfer-encoding', 'connection', 'content-length', 'server', 'date'):
                    self.send_header(name, value)
            self.send_header('Content-Length', answer.getheader('Content-Length', '0') if self.command == 'HEAD' else str(len(data)))
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(data)
        finally:
            upstream.close()

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward


# ------------------------------------------------------------------ the load
class Load:
    """What was sent and acknowledged, in the form ledger_check.py reads."""

    def __init__(self, path):
        self.lock, self.file = threading.Lock(), open(path, 'w', encoding='utf-8')
        self.sent, self.acked, self.errors = {}, {}, {}
        self.sent_at, self.acked_at = {}, {}

    def line(self, kind, actor, op, *more):
        now = time.time()
        with self.lock:
            self.file.write(' '.join((kind, f'{now:.6f}', actor, op, *map(str, more))) + '\n')
            if kind == 'sent':
                self.sent[op], self.sent_at[op] = actor, now
            elif kind == 'ack':
                self.acked.setdefault(op, (actor, set()))[1].add(int(more[0]))
                self.acked_at.setdefault(op, now)
            else:
                self.errors[more[0]] = self.errors.get(more[0], 0) + 1

    def acknowledged(self, actor, since):
        """The actor's ids first sent after `since` and acknowledged."""
        with self.lock:
            return {op for op, (a, _) in self.acked.items() if a == actor and self.sent_at[op] > since}

    def copy(self):
        self.file.flush()
        with self.lock:
            return dict(self.sent), {op: (a, set(s)) for op, (a, s) in self.acked.items()}


class Writer(threading.Thread):
    """One actor's writes, one after another, through the nodes of `targets`."""

    def __init__(self, load, actor, targets, lane=None):
        super().__init__(daemon=True)
        self.load, self.actor, self.targets, self.stopping = load, actor, targets, threading.Event()
        self.prefix = actor.replace('/', '.')
        if lane is not None:
            self.prefix += f'-{lane}'
        self.going, self.between = threading.Event(), threading.Event()
        self.going.set()
        self.start()

    def pause(self):
        """No write is under way once this returns True, until `going` is set."""
        self.going.clear()
        time.sleep(0.01)  # one just let go has begun by now
        return self.between.wait(10)

    def attempt(self, port, op):
        connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
        try:
            connection.request('POST', f'/actor/{full(self.actor)}/op?id={op}')
            answer = connection.getresponse()
            body = answer.read().decode(errors='replace').strip()
            return (int(body), None) if answer.status == 200 and body.isdigit() else (None, f'http-{answer.status}')
        except (OSError, http.client.HTTPException) as error:
            return None, type(error).__name__
        finally:
            connection.close()

    def run(self):
        n, turn, due = 0, 0, time.monotonic()
        while not self.stopping.is_set():
            self.between.set()
            self.going.wait()
            self.between.clear()
            if self.stopping.is_set():
                return
            n, op = n + 1, f'{self.prefix}-{n + 1}'
            self.load.line('sent', self.actor, op)
            while True:
                targets = self.targets
                seq, why = self.attempt(targets[turn % len(targets)], op)
                turn += 1
                if why is None:
                    self.load.line('ack', self.actor, op, seq)
                    break
                self.load.line('err', self.actor, op, why)
                if self.stopping.wait(0.25):
                    return
            due = max(due + 1 / RATE, time.monotonic())
            self.stopping.wait(max(0, due - time.monotonic()))

    def stop(self):
        self.stopping.set()
        self.going.set()
        self.join(40)


# ------------------------------------------------------------------ the cluster
class Cluster:
    app, nodes, key = APP, 'abc', ()  # `key`: what a command says for an encrypted app

    def __init__(self, args):
        self.args, self.dir = args, pathlib.Path(args.dir)
        self.binary = {'old': args.old, 'new': args.new}
        host, port = args.endpoint.removeprefix('http://').split(':')
        self.upstream = (host, int(port))
        self.port = {n: args.port_base + i for i, n in enumerate('abc', 1)}
        self.metrics_port = {n: args.port_base + 6 + i for i, n in enumerate('abc', 1)}
        self.proxy = {n: Proxy(self.upstream) for n in 'abc'}
        self.child, self.side = {}, {}
        self.load = Load(self.dir / 'load.log')
        self.writers = {}

    def label(self, node):
        return f'{node} ({self.args.old_label if self.side[node] == "old" else "new"})'

    def log(self, node):
        return self.dir / f'{node}.log'

    # -- processes
    def start(self, node, side):
        i = 'abc'.index(node) + 1
        base = self.args.port_base
        for part in ('data', 'cache'):
            (self.dir / node / part).mkdir(mode=0o700, parents=True, exist_ok=True)
        (self.dir / node).chmod(0o700)
        command = [self.binary[side], 'serve', '--app', self.app, '--bucket', self.args.bucket, '--node-id', node,
                   '--data-dir', self.dir / node / 'data', '--cache-dir', self.dir / node / 'cache',
                   '--listen', f'127.0.0.1:{base + i}', '--advertise', f'http://127.0.0.1:{base + i}',
                   '--cluster-listen', f'127.0.0.1:{base + 3 + i}', '--cluster-advertise', f'https://127.0.0.1:{base + 3 + i}',
                   '--metrics-listen', f'127.0.0.1:{base + 6 + i}', '--no-placement', '--secrets-key', self.args.secrets_key]
        with open(self.log(node), 'ab') as log:
            log.write(f'=== start {side}\n'.encode())
            log.flush()
            self.child[node] = subprocess.Popen(
                [str(c) for c in command], stdout=log, stderr=log, stdin=subprocess.DEVNULL,
                env={**self.args.env, 'AWS_ENDPOINT': f'http://127.0.0.1:{self.proxy[node].server_address[1]}'})
        self.side[node] = side

    def ready(self, node, secs=90):
        def answers():
            if self.child[node].poll() is not None:
                raise Stop(f'node {self.label(node)} exited before it was ready: {self.tail(node)}')
            try:
                return self.get(self.port[node], '/_wasmkeep/ready')[0] == 200
            except OSError:
                return False
        if not until(answers, secs):
            raise Stop(f'node {self.label(node)} is not ready after {secs} s: {self.tail(node)}')
        if not until(lambda: self.state(node) == 'serving', 60):
            raise Stop(f'node {self.label(node)} does not say `serving`: {self.state(node)}')

    def tail(self, node):
        return ' | '.join(self.log(node).read_text(errors='replace').splitlines()[-3:])[-500:]

    def end(self, node, number):
        self.child[node].send_signal(number)
        try:
            return self.child[node].wait(60)
        except subprocess.TimeoutExpired:
            self.child[node].kill()
            self.child[node].wait()
            say('FAIL', f'node {self.label(node)} did not stop within 60 s of SIGTERM')

    def end_all(self):
        for writer in self.writers.values():
            writer.stopping.set()
        for child in self.child.values():
            if child.poll() is None:
                child.kill()

    # -- what is read
    @staticmethod
    def get(port, path, secs=30):
        connection = http.client.HTTPConnection('127.0.0.1', port, timeout=secs)
        try:
            connection.request('GET', path)
            answer = connection.getresponse()
            return answer.status, answer.read().decode(errors='replace')
        finally:
            connection.close()

    def cli(self, side, *words, ok=True):
        done = subprocess.run([str(w) for w in (self.binary[side], *words, '--bucket', self.args.bucket)],
                              capture_output=True, text=True, env=self.args.env, timeout=180, stdin=subprocess.DEVNULL, check=False)
        text = (done.stdout + done.stderr).strip()
        if ok and done.returncode != 0:
            raise Stop(f'`{" ".join(map(str, words[:3]))}` ({side} CLI): exit {done.returncode}: {text[-500:]}')
        return done.returncode, text

    def state(self, node):
        _, text = self.cli('new', 'cluster', 'status', ok=False)
        rows = [line.split() for line in text.splitlines()]
        return next((r[3] for r in rows if len(r) > 3 and r[0] == node and r[1] == 'yes'), 'not live')

    def record(self, actor):
        bucket, _, prefix = self.args.bucket.removeprefix('s3://').partition('/')
        key = f'{prefix}/state/{self.app}/owners/{full(actor)}'
        env = self.args.env
        done = subprocess.run(
            ['curl', '-sf', '--aws-sigv4', f'aws:amz:{env["AWS_REGION"]}:s3', '--user',
             f'{env["AWS_ACCESS_KEY_ID"]}:{env["AWS_SECRET_ACCESS_KEY"]}', f'{self.args.endpoint}/{bucket}/{key}'],
            capture_output=True, text=True, check=False)
        return record_of(done.stdout)

    def metric(self, node, name, match=''):
        try:
            _, page = self.get(self.metrics_port[node], '/metrics', 5)
        except OSError:
            return 0.0
        return sum(float(line.rsplit(' ', 1)[1]) for line in page.splitlines()
                   if re.match(rf'{name}[{{ ]', line) and match in line)

    def early(self, node, outcome):
        """`wasmkeep_early_objects_total` of `node`; `None` if it has none."""
        _, page = self.get(self.metrics_port[node], '/metrics', 5)
        found = re.search(rf'^wasmkeep_early_objects_total{{outcome="{outcome}"}} (\d+)', page, re.M)
        return int(found[1]) if found else None

    # -- the load
    def write(self, actor, nodes):
        self.writers[actor] = Writer(self.load, actor, [self.port[n] for n in nodes])

    def ports(self, nodes):
        return [self.port[n] for n in nodes]


def until(true, secs, every=0.3):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        if true():
            return True
        time.sleep(every)
    return False


# ------------------------------------------------------------------ the phase
def levels(c, when):
    """Each record of the steady load names a witness, and tenures are
    acknowledged there: a phase of strict writes would show nothing. Not all of
    them at one moment: a witness whose disk takes more than a second, as on a
    busy machine, ends the level until it answers again. There a restore, or a
    record that names a new witness, can take half a minute as well: the wait
    ends with the first look that is good, so a long one costs a good run nothing."""
    names = [f's{i}' for i in range(STEADY)]
    left, peer = [], {}

    def at_the_level():
        left[:] = [a for a in names if not c.record(a)['witness']]
        peer.update({n: int(c.metric(n, 'wasmkeep_witness_tenures', 'level="peer"')) for n in 'abc'})
        return not left and sum(peer.values()) >= STEADY
    good = until(at_the_level, 90, 2) or (not left and sum(peer.values()) > 0)
    text = f'{when}: tenures at the level, by node: ' + ', '.join(f'{c.label(n)} {k}' for n, k in peer.items())
    if good:
        say('PASS', f'{text}; the record of each of the {STEADY} steady actors names a witness')
    else:
        say('FAIL', f'{text}; records that name no witness: {left or "none"}')


def roll(c, node, phase='peer-held'):
    say('STEP', f'{phase}-roll-{node}')
    before = len(c.load.copy()[1])
    c.cli('new', 'cluster', 'drain', node)
    if not until(lambda: c.state(node) == 'drained', 120, 1):
        say('FAIL', f'node {c.label(node)} does not drain: {c.state(node)}')
    c.end(node, signal.SIGTERM)
    c.cli('new', 'cluster', 'undrain', node, '--force')
    c.start(node, 'new')
    c.ready(node)
    count = len(c.load.copy()[1]) - before
    if phase == 'gated' and not count:
        raise Stop(f'no writes acknowledged while replacing {node}')
    say('PASS', f'node {node} drained, stopped and replaced under load: {count} writes acknowledged meanwhile')
    if phase == 'peer-held':
        levels(c, f'after {node}')


def find(c, prefix, owner, cases):
    """Actors held by `owner`, PER_CASE for each witness that `cases` asks for:
    {witness: [actor]}. The witness follows from the name, so more are made until
    there are enough."""
    others, found, made = {n for n, _ in cases}, {n: [] for n, _ in cases}, 0
    while made < 60 and any(len(v) < PER_CASE for v in found.values()):
        batch = [f'{prefix}{made + i}' for i in range(6)]
        made += len(batch)
        for actor in batch:
            c.write(actor, [owner])
        until(lambda: all(c.record(a)['witness'] for a in batch), 30, 1)
        for actor in batch:
            r = c.record(actor)
            if r['holder'] == owner and r['witness'] in others and len(found[r['witness']]) < PER_CASE:
                found[r['witness']].append(actor)
            else:
                c.writers[actor].stop()
    if any(len(v) < PER_CASE for v in found.values()):
        raise Stop(f'no {PER_CASE} actors on {owner} for each witness in {made} tried: {found}')
    return found


def tail_on_witness(c, owner, actors):
    """Kills `owner` once each of `actors` has writes that only its witness
    holds: {actor: ids}. The uploads are kept back between two writes of those
    actors, so that a write is of the tail or in the bucket, never in doubt."""
    proxy = c.proxy[owner]
    for go in range(1, SETUPS + 1):
        if not all([c.writers[a].pause() for a in actors]):
            raise Stop(f'a write to {actors} does not end')
        time.sleep(0.4)  # what they wrote is uploaded
        passed, dropped = proxy.passed, proxy.dropped
        proxy.holding = True
        since = time.time()
        for actor in actors:
            c.writers[actor].going.set()
        enough = until(lambda since=since: all(len(c.load.acknowledged(a, since)) >= LEAST_TAIL for a in actors), 1.9, 0.02)
        if enough or go == SETUPS:
            break
        # A witness whose disk stood still acknowledges nothing for a moment, on
        # a busy machine. Nobody is killed yet: the uploads go on, and the tail
        # is made again once the level is back.
        short = ', '.join(f'{a} {len(c.load.acknowledged(a, since))}' for a in actors)
        proxy.holding = False
        say('NOTE', f'peer-held: no tail of {LEAST_TAIL} for each actor yet ({short}); made again ({go} of {SETUPS - 1})')
        if not until(lambda: proxy.kept == 0, 10, 0.05):
            raise Stop(f'the proxy of {owner} still keeps {proxy.kept} writes that it was to send on')
        time.sleep(3)
    c.child[owner].kill()
    c.child[owner].wait()
    leaked = proxy.passed - passed
    if not until(lambda: proxy.kept == 0, 10, 0.05):
        raise Stop(f'the proxy of {owner} still keeps {proxy.kept} writes of a node that is dead')
    tails = {a: c.load.acknowledged(a, since) for a in actors}
    proxy.holding = False
    counts = ', '.join(f'{a} {len(t)}' for a, t in tails.items())
    if enough:
        say('PASS', f'{c.label(owner)} killed with writes acknowledged that the bucket never got: {counts} '
                    f'({proxy.dropped - dropped} uploads dropped, {leaked} of other actors sent on just before)')
    else:
        say('FAIL', f'{c.label(owner)} killed, but not every actor had {LEAST_TAIL} writes on its witness alone: {counts}')
    return tails


def kill(c, name, owner, cases):
    """One owner killed. `cases`: (witness, who takes over)."""
    say('STEP', f'peer-held-kill-{name}')
    found = find(c, f'{name}-', owner, cases)
    taker = {a: t for w, t in cases for a in found[w]}
    for actor, node in taker.items():
        c.writers[actor].targets = c.ports([node])
    time.sleep(3)
    before = {a: c.record(a) for a in taker}
    for witness, node in cases:
        for actor in found[witness]:
            r = before[actor]
            if (r['holder'], r['witness']) != (owner, witness):
                raise Stop(f'{actor} is on {r["holder"]} with witness {r["witness"]}, not on {owner} with {witness}')
        say('PASS', f'owner {c.label(owner)}, witness {c.label(witness)}: {", ".join(found[witness])}; {c.label(node)} is to take over')
    side = c.side[owner]
    marks = {n: c.log(n).stat().st_size for n in 'abc'}
    used = {n: c.early(n, 'used') for n in 'abc' if n != owner}
    begun = time.time()
    tails = tail_on_witness(c, owner, list(taker))
    for witness, node in cases:
        for actor in found[witness]:
            what = f'{actor}: written on {c.label(owner)}, held by {c.label(witness)}, taken over by {c.label(node)}'
            died = time.time()
            if not until(lambda actor=actor, died=died: c.load.acknowledged(actor, died), 90):
                say('FAIL', f'{what}: no write acknowledged within 90 s of the kill (record {c.record(actor)})')
                continue
            with open(c.log(node), encoding='utf-8', errors='replace') as log:
                log.seek(marks[node])
                read = sealed(log.read(), actor)
            now = c.record(actor)
            status, body = c.get(c.port[node], f'/actor/{CLASS}/{actor}/export')
            there = {line.split()[1] for line in body.splitlines()} if status == 200 else set()
            lost = tails[actor] - there
            if now['holder'] == node and any(w == witness and s >= LEAST_TAIL for w, s, _ in read) and not lost:
                say('PASS', f'{what}: it read {read[-1][1]} segments from that store, and all {len(tails[actor])} writes of the tail are there')
            else:
                say('FAIL', f'{what}: holder {now["holder"]}, tails read {read}, lost {sorted(lost)} of {len(tails[actor])}')
            if not read:
                continue
            with c.proxy[node].lock:
                early = read_between(c.proxy[node].reads, actor, begun, read[0][2])
            took = f'took over {read[0][2] - begun:.1f} s after the kill'
            if used[node] is None:
                say('FAIL' if early else 'PASS', f'{actor}: {c.label(node)}, a release that does not read early, read {early} objects of it before the takeover, and {took}')
            else:
                say('PASS' if early else 'FAIL', f'{actor}: {c.label(node)} read {early} objects of it while its owner was only suspected, and {took}')
    for node, before_it in used.items():
        if before_it is not None:
            now = c.early(node, 'used')
            say('PASS' if now > before_it else 'FAIL', f'{c.label(node)} used {now - before_it} objects read early in the restores that followed, '
                f'of {c.early(node, "read")} read and {c.early(node, "dropped")} dropped since its start')
    c.start(owner, side)
    c.ready(owner)
    for actor in taker:
        c.writers[actor].stop()
    levels(c, f'with {owner} back')


def read_all(c, actors):
    """What each node, and the bucket alone, holds: {who: {actor: [(seq, id)]}}."""
    quiet = until(lambda: not any(c.metric(n, 'wasmkeep_witness_backlog_bytes') for n in c.nodes), 60)
    if not quiet:
        say('FAIL', 'a backlog of writes that the bucket does not hold is still there a minute after the last write')
    held = {}
    for node in c.nodes:
        got = held[f'node {c.label(node)}'] = {}
        for actor in actors:
            def ask(actor=actor, node=node, got=got):
                try:
                    status, body = c.get(c.port[node], f'/actor/{full(actor)}/export')
                except OSError:
                    return False
                if status == 200:
                    got[actor] = [(int(s), i) for s, i in (line.split() for line in body.splitlines())]
                return status == 200
            if not until(ask, 60):
                say('FAIL', f'{actor} cannot be read through {c.label(node)}')
    got = held['the bucket alone'] = {}
    for actor in actors:
        database = c.dir / 'export.db'
        database.unlink(missing_ok=True)
        code, text = c.cli('new', 'actor', 'export', c.app, full(actor), '--output', database, *c.key, ok=False)
        if code != 0:
            say('FAIL', f'{actor} cannot be exported from the bucket: exit {code}: {text[-300:]}')
            break
        connection = sqlite3.connect(f'file:{database}?mode=ro&immutable=1', uri=True)
        got[actor] = connection.execute('SELECT seq, id FROM ops ORDER BY seq').fetchall()
        connection.close()
    return held


def verdict(c):
    say('STEP', 'peer-held-every-write')
    for writer in c.writers.values():
        writer.stop()
    sent, acked = c.load.copy()
    actors = sorted(set(sent.values()))
    for who, exports in read_all(c, actors).items():
        lost, other = missing(sent, acked, exports)
        if not lost and not other:
            say('PASS', f'{who}: all {len(acked)} acknowledged writes of {len(actors)} actors are there, each once')
        else:
            say('FAIL', f'{who}: {len(lost)} acknowledged writes lost ({sorted(lost)[:8]}), and {other or "nothing else"}')
    say('NOTE', f'{len(sent)} writes sent, {len(acked)} acknowledged; attempts sent again: '
                + (', '.join(f'{k} x{v}' for k, v in sorted(c.load.errors.items())) or 'none'))


def planted(c):
    """The check must be able to fail: a tail given up for good."""
    say('STEP', 'peer-held-planted-loss')
    owner, witness = 'a', 'b'
    actor = find(c, 'planted-', owner, [(witness, None)])[witness][0]
    time.sleep(2)
    tail = tail_on_witness(c, owner, [actor])[actor]
    # The witness too: from 0.19.1 on it brings such a tail into the bucket by itself.
    c.child[witness].kill()
    c.child[witness].wait()
    for writer in c.writers.values():
        writer.stop()
    given = []

    def give_up():
        given[:] = c.cli('new', 'actor', 'accept-loss', '--yes', '--app', APP, f'{CLASS}/{actor}', ok=False)
        return given[0] == 0 and c.record(actor)['holder'] is None and c.record(actor)['witness'] is None
    if not until(give_up, 90, 2):
        raise Stop(f'accept-loss of {actor}: exit {given[0]}: {given[1][-400:]}')
    for node in (witness, owner):
        c.start(node, 'new')
    for node in (witness, owner):
        c.ready(node)
    sent, acked = c.load.copy()
    for who, exports in read_all(c, sorted(set(sent.values()))).items():
        lost, other = missing(sent, acked, exports)
        if lost == tail and not other:
            say('PASS', f'{who}: with the tail of {actor} given up, the check misses exactly its {len(tail)} writes')
        else:
            say('FAIL', f'{who}: {len(tail)} writes of {actor} were given up, and the check misses {sorted(lost)[:8]} and {other or "nothing else"}')


def run(c):
    say('STEP', 'peer-held-start')
    c.cli('old', 'app', 'format', '--app', APP, '--enable')
    c.cli('old', 'deploy', '--no-project', '--app', APP, '--actor', f'{CLASS}={c.args.guest}',
          '--access', f'{CLASS}=open', '--writes', f'{CLASS}=peer-held')
    for node in 'abc':
        c.start(node, 'old')
    for node in 'abc':
        c.ready(node)
    for i in range(STEADY):
        c.write(f's{i}', 'abc'[i % 3:] + 'abc'[:i % 3])
    levels(c, 'before the roll')
    roll(c, 'a')
    kill(c, 'old-owner', 'b', [('a', 'c'), ('c', 'a')])
    roll(c, 'b')
    kill(c, 'new-owner', 'a', [('c', 'b'), ('b', 'c')])
    roll(c, 'c')
    if c.args.finalize:
        say('STEP', 'peer-held-finalize')
        code, text = c.cli('new', 'cluster', 'upgrade', 'finalize', '--app', APP, '--yes', ok=False)
        say('PASS' if code == 0 else 'FAIL', f'cluster upgrade finalize under load: exit {code}: {text[-300:]}')
        levels(c, 'after the finalize')
    verdict(c)
    planted(c)


def main(phase=run, description=__doc__):
    import os
    p = argparse.ArgumentParser(description=description.split('\n\n')[0])
    p.add_argument('--old', required=True, help='the old release\'s binary')
    p.add_argument('--old-label', required=True)
    p.add_argument('--new', required=True, help='this checkout\'s binary')
    p.add_argument('--endpoint', required=True, help='http://HOST:PORT of the S3 server')
    p.add_argument('--bucket', required=True, help='s3://BUCKET/PREFIX, nothing under it yet')
    p.add_argument('--guest', required=True, help='bench/ledger, built')
    p.add_argument('--secrets-key', required=True)
    p.add_argument('--port-base', type=int, required=True, help='nine ports from BASE + 1')
    p.add_argument('--dir', required=True)
    p.add_argument('--finalize', action='store_true', help='the two sides are a minor version apart')
    args = p.parse_args()
    args.env = {k: v for k, v in os.environ.items() if k != 'AWS_ENDPOINT'} | {'AWS_ENDPOINT': args.endpoint}
    cluster = Cluster(args)

    def leave(*_):
        cluster.end_all()
        os._exit(143)
    signal.signal(signal.SIGTERM, leave)
    signal.signal(signal.SIGINT, leave)
    try:
        phase(cluster)
    except Stop as why:
        say('FAIL', f'the phase stopped: {why}')
    finally:
        cluster.end_all()
    say('END')


if __name__ == '__main__':
    sys.exit(main())
