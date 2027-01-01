"""Roll three nodes with gated writes (ADR 0067). Kill an old and a new owner.

The ordinary ledger guest writes a token with exec and an id with exec-durable.
On each victim, let one token through after its upload waits. Then hold back
the first eight ids of that actor and kill the owner. The same writers retry
those ids on a survivor of the other version before the owner comes back: the
new release goes on from what the old one wrote, and the old one from the new.
"""
import http.client
import importlib.util
import pathlib
import select
import signal
import sqlite3
import subprocess

spec = importlib.util.spec_from_file_location('peer_held', pathlib.Path(__file__).with_name('peer-held.py'))
HELD = importlib.util.module_from_spec(spec)
spec.loader.exec_module(HELD)
say, until, Stop = HELD.say, HELD.until, HELD.Stop
LANES = 8
HOT = ('gated/hot-0', 'gated/hot-1')
SINGLE = ('gated/single-0', 'gated/single-1', 'gated/single-2')


class Lane(HELD.Writer):
    """A writer with its own ids. Keep the outcome of its first attempt."""

    def __init__(self, load, actor, targets, lane):
        self.first, self.confirmed = None, 0
        super().__init__(load, actor, targets, lane)

    def attempt(self, port, op):
        seq, why = super().attempt(port, op)
        if self.first is None:
            self.first = op, why
        if why is None:
            self.confirmed += 1
        return seq, why


def write(c, actor, nodes, count):
    lanes = []
    for i in range(count):
        writer = Lane(c.load, actor, c.ports(nodes), i)
        c.writers[actor, i] = writer
        lanes.append(writer)
    return lanes


def progress(c):
    """Each lane must get an answer, including after the last roll."""
    before = {w: w.confirmed for w in c.writers.values()}
    if not before:
        raise Stop('no gated writers')
    if not until(lambda: all(w.confirmed > n for w, n in before.items()), 30):
        stuck = [w.prefix for w, n in before.items() if w.confirmed == n]
        raise Stop(f'no new answer within 30 s for {stuck}')


def held(c, owner, count):
    proxy = c.proxy[owner]
    answers = 0

    def enough():
        nonlocal answers
        if proxy.kept:
            answers = int(c.metric(owner, 'wasmkeep_gated_answers'))
            return answers >= count and proxy.kept
        return False

    if not until(enough, 4, 0.02):
        raise Stop(f'{c.label(owner)}: wanted {count} held answers and a blocked upload within 4 s, '
                   f'got {answers} answers and {proxy.kept} uploads')
    return answers


def plain(c, owner, actor):
    """A warm actor: its first upload cannot be the creation of its tables."""
    path = f'/actor/{actor}'
    status, body = c.get(c.port[owner], path + '/head')
    if status != 200 or body.strip() != '0':
        raise Stop(f'{actor}: expected an empty ledger on {owner}, got {status} {body[:100]}')
    proxy = c.proxy[owner]
    connection = http.client.HTTPConnection('127.0.0.1', c.port[owner], timeout=10)
    proxy.shut = (f'/actors/{actor}/',)
    try:
        connection.request('POST', path + '?t=1')
        count = held(c, owner, 1)
        if select.select([connection.sock], [], [], 0)[0]:
            raise Stop(f'{actor}: the plain write answered before its upload')
        proxy.shut = ()
        answer = connection.getresponse()
        if answer.status != 200 or answer.read().strip() != b'ok' or answer.getheader('x-wasmkeep-node') != owner:
            raise Stop(f'{actor}: no plain write confirmed by {owner} after the upload (HTTP {answer.status})')
    except (OSError, http.client.HTTPException) as why:
        raise Stop(f'{actor}: plain write through {owner} failed: {why}') from why
    finally:
        proxy.shut = ()
        connection.close()
    say('PASS', f'{c.label(owner)}: {count} held, the plain write answered only after uploads resumed')


def kill(c, owner, survivor):
    side = c.side[owner]
    if c.side[survivor] == side:
        raise Stop(f'{owner} and {survivor} are of one version: nothing would cross')
    actor = f'gated/kill-{side}'
    say('STEP', f'gated-kill-{side}')
    plain(c, owner, actor)
    proxy = c.proxy[owner]
    dropped = proxy.dropped
    proxy.holding = True
    lanes = write(c, actor, owner, LANES)
    count = held(c, owner, LANES)
    if any(w.first is not None for w in lanes):
        raise Stop(f'{actor}: a request ended before the kill')
    child = c.child[owner]
    child.kill()
    try:
        code = child.wait(timeout=5)
    except subprocess.TimeoutExpired as why:
        raise Stop(f'{owner} still running 5 s after SIGKILL') from why
    if code != -signal.SIGKILL:
        raise Stop(f'{owner} did not die by SIGKILL')
    for writer in lanes:
        writer.targets = c.ports(survivor)
    if not until(lambda: not proxy.kept and proxy.dropped > dropped, 5, 0.05):
        raise Stop(f'{owner}: proxy did not drop all uploads within 5 s')
    proxy.holding = False
    if not until(lambda: all(w.first for w in lanes), 6, 0.05):
        raise Stop(f'{actor}: requests still open 6 s after the kill')
    retry = {op for op, why in (w.first for w in lanes) if why and not why.startswith('http-')}
    if len(retry) != LANES:
        raise Stop(f'{actor}: {len(retry)} of {LANES} ids need a retry after the kill')
    if not until(lambda: retry <= c.load.acknowledged(actor, 0), 60):
        raise Stop(f'{actor}: {survivor} did not confirm {sorted(retry - c.load.acknowledged(actor, 0))} within 60 s')
    say('PASS', f'{c.label(owner)} killed with {count} answers held, {proxy.dropped - dropped} uploads dropped, '
                f'{c.label(survivor)} confirmed all {len(retry)} retries')
    c.start(owner, side)
    c.ready(owner)


def check_rows(sent, acked, rows):
    if not acked or sent.keys() != acked.keys():
        raise Stop(f'{len(sent)} sent, {len(acked)} acknowledged')
    lost, other = HELD.missing(sent, acked, rows)
    if lost or other:
        raise Stop(f'{len(lost)} acknowledged writes lost ({sorted(lost)[:8]}), other errors {other}')


def plant(rows, actor):
    """Remove the last row from a copy. That leaves no hole in the numbers."""
    if not rows.get(actor):
        raise Stop(f'no row of {actor} to remove')
    return {**rows, actor: rows[actor][:-1]}, rows[actor][-1][1]


def tokens(c, actor):
    for node in c.nodes:
        status, body = c.get(c.port[node], f'/actor/{actor}')
        if status != 200 or body.splitlines() != ['1']:
            raise Stop(f'{actor}: expected one plain write through {node}, got {status} {body[:100]}')
    database = c.dir / f'{actor.split("/")[-1]}.db'
    c.cli('new', 'actor', 'export', c.app, actor, '--output', database)
    with sqlite3.connect(f'file:{database}?mode=ro&immutable=1', uri=True) as db:
        if db.execute('SELECT token FROM ledger').fetchall() != [(1,)]:
            raise Stop(f'{actor}: expected one plain write in the bucket')


def verdict(c):
    say('STEP', 'gated-every-write')
    progress(c)
    actors = sorted({a for a, _ in c.writers})
    for w in c.writers.values():
        w.going.clear()
    if not until(lambda: all(w.between.is_set() for w in c.writers.values()), 15, 0.05):
        raise Stop('writers did not finish their last write within 15 s')
    for w in c.writers.values():
        w.stop()
    sent, acked = c.load.copy()
    for actor in ('gated/kill-old', 'gated/kill-new'):
        tokens(c, actor)
    sources = HELD.read_all(c, actors)
    if len(sources) != 4 or 'the bucket alone' not in sources:
        raise Stop(f'expected three nodes and the bucket, got {list(sources)}')
    for who, rows in sources.items():
        try:
            check_rows(sent, acked, rows)
        except Stop as why:
            raise Stop(f'{who}: {why}') from why
        say('PASS', f'{who}: {len(acked)} acknowledged ids of {len(actors)} actors and two plain writes, each once')
    say('STEP', 'gated-planted-loss')
    for who, rows in sources.items():
        changed, op = plant(rows, 'gated/kill-old')
        if HELD.missing(sent, acked, changed) != ({op}, {}):
            raise Stop(f'{who}: the check did not find exactly the missing id {op}')
        say('PASS', f'{who}: the check found exactly the id removed from a copy ({op})')


def run(c):
    def expired(*_):
        raise Stop('gated upgrade did not finish within 240 s')

    signal.signal(signal.SIGALRM, expired)
    signal.alarm(240)
    say('STEP', 'gated-start')
    c.app = 'mv/gated'
    c.cli('old', 'app', 'format', '--app', c.app, '--enable')
    c.cli('old', 'deploy', '--no-project', '--app', c.app, '--actor', f'gated={c.args.guest}',
          '--access', 'gated=open', '--writes', 'gated=gated')
    for node in c.nodes:
        c.start(node, 'old')
    for node in c.nodes:
        c.ready(node)
    # Start through c so a and b have only the test actor at each kill.
    for actor in HOT + SINGLE:
        write(c, actor, 'cab', LANES if actor in HOT else 1)
    progress(c)
    say('PASS', f'{len(c.writers)} writers on {len(HOT)} hot and {len(SINGLE)} single ledgers')
    HELD.roll(c, 'a', 'gated')
    kill(c, 'b', 'a')
    HELD.roll(c, 'b', 'gated')
    kill(c, 'a', 'c')
    HELD.roll(c, 'c', 'gated')
    if c.args.finalize:
        say('STEP', 'gated-finalize')
        c.cli('new', 'cluster', 'upgrade', 'finalize', '--app', c.app, '--yes')
        say('PASS', 'finalized under load')
    verdict(c)
    signal.alarm(0)


if __name__ == '__main__':
    HELD.main(run, __doc__)
