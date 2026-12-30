#!/usr/bin/env python3
"""Measure one app on 3, 6 and 9 local nodes against a fresh bucket each.

Build the release CLI and, in bench/ledger, run
cargo build --release --target wasm32-wasip2 --features durable --target-dir target/durable
Use a disposable local S3 fixture. It keeps the buckets until it exits.

Actors stay resident. The full run has 60 s at rest and 18 s of writes.
Each second we visit the same 100 actors (or all if fewer), rotating
the entry node. A reply from another node counts as a forward.
Write times start when the write was due. A star beside writes/s means
the run fell short of its target. Takeover starts at
SIGKILL. Spread means the original even split, within one actor.
The table shows the mean per node and the sum. A dash means no even
split within 12 seconds of readiness (one second in smoke).
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import csv
from http.client import HTTPConnection
from importlib import import_module
import math
import os
from pathlib import Path
import re
import secrets
import signal
from statistics import median
import subprocess
import sys
import tempfile
from time import monotonic, sleep

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
idle = import_module('idle-requests')
own_port = idle.own_port

CLI = HERE.parent / 'target/release/wasmkeep'
LEDGER = HERE / 'ledger/target/durable/wasm32-wasip2/release/ledger.wasm'


def endpoint(value):
    match = re.fullmatch(r'http://127[.]0[.]0[.]1:([0-9]{1,5})', value.removesuffix('/'))
    if not match or not 0 < int(match[1]) < 65536:
        raise argparse.ArgumentTypeError('use http://127.0.0.1:PORT without credentials')
    return value.rstrip('/')


def metrics(page):
    resident = re.search(r'^wasmkeep_actors_resident (\d+)$', page, re.M)
    if not resident:
        raise ValueError('missing resident count')
    counts = Counter()
    for (op, family, _), count in idle.bucket_requests(page).items():
        counts[op, family] += count
    return int(resident[1]), counts


def check_tokens(actor, expected, node, body):
    seen = Counter(map(int, body.splitlines()))
    want = Counter(expected)
    if seen != want:
        raise ValueError(f'actor {actor} through {node}: missing {want - seen}, extra {seen - want}')


def check(actor, expected, replies):
    """Each entry node must return exactly one copy of each token."""
    if len(replies) != 2:
        raise ValueError(f'actor {actor} must be read through two nodes')
    for node, body in replies.items():
        check_tokens(actor, expected, node, body)


def usage(pid):
    # Fields 14, 15 and 24 after skipping pid and the parenthesized name.
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')
    return cpu, int(fields[21]) * os.sysconf('SC_PAGE_SIZE')


class Node:
    def __init__(self, name, root, bucket, env):
        self.name, self.root, self.bucket, self.env = name, root, bucket, env
        self.log = root / f'{name}.log'
        self.child = None

    def spawn(self):
        public, peer = own_port.picked(), own_port.picked()
        with self.log.open('w') as log:
            self.child = subprocess.Popen([
                CLI, 'serve', '--app', 'bench/nodes', '--bucket', self.bucket,
                '--node-id', self.name, '--data-dir', self.root / self.name,
                '--cache-dir', self.root / f'cache-{self.name}', '--idle-timeout-secs', '600',
                '--listen', public, '--advertise', f'http://{public}',
                '--cluster-listen', peer, '--cluster-advertise', f'https://{peer}',
                '--metrics-listen', '127.0.0.1:0',
            ], env=self.env, stdout=log, stderr=log)
        return self.child

    def start(self):
        _, self.public, self.metric = own_port.start(self.spawn, self.log, 60)
        deadline = monotonic() + 30
        while self.child.poll() is None and monotonic() < deadline:
            try:
                idle.http(f'http://{self.public}/_wasmkeep/ready')
                return
            except OSError:
                sleep(.05)
        raise RuntimeError(f'{self.name} not ready: {self.log.read_text()[-1500:]}')

    def sample(self):
        if self.child.poll() is not None:
            raise RuntimeError(f'{self.name} exited: {self.log.read_text()[-1500:]}')
        return metrics(idle.http(f'http://{self.metric}/metrics'))

    def request(self, actor, token=None):
        path = '/' + f'actor/ledger/{actor}'
        conn = HTTPConnection(self.public, timeout=35)
        try:
            if token is None:
                conn.request('GET', path)
            else:
                conn.request('POST', f'{path}?t={token}')
            response = conn.getresponse()
            body = response.read().decode()
            if token is None and response.status == 503:
                return None
            if response.status != 200 or (token is not None and body.strip() != 'ok'):
                raise RuntimeError(f'{self.name} actor {actor}: HTTP {response.status} {body[:200]}')
            owner = response.getheader('x-wasmkeep-node')
            if not owner:
                raise RuntimeError(f'actor {actor} answered without an owner')
            return owner, body
        finally:
            conn.close()


@contextmanager
def workers(nodes, count):
    with ThreadPoolExecutor(count) as pool:
        try:
            yield pool
        except KeyboardInterrupt:
            # Unblock startup and kept GETs before joining the workers.
            pool.shutdown(wait=False, cancel_futures=True)
            for node in nodes:
                if node.child is not None:
                    node.child.terminate()
            raise


def sample(nodes, owners, times=None):
    expected = Counter(owners)
    pages = {}
    for n in nodes:
        start = monotonic()
        pages[n.name] = n.sample()
        if times is not None:
            times[n.name] = (start + monotonic()) / 2
    if Counter({n: count for n, (count, _) in pages.items()}) != expected:
        raise RuntimeError('resident counts disagree with the actors served')
    return {n: counts for n, (_, counts) in pages.items()}


def bucket(rows, phase, before, after, seconds=None):
    """Report idle rates or takeover counts. Sum statuses only once."""
    unit = 'requests_s' if seconds else 'requests'
    total = Counter()
    for node, counts in after.items():
        elapsed = seconds[node] if isinstance(seconds, dict) else seconds
        delta = counts.copy()
        delta.subtract(before[node])
        if any(v < 0 for v in delta.values()):
            raise ValueError('bucket counter decreased')
        values = Counter()
        for (op, family), count in delta.items():
            if count:
                value = count / elapsed if elapsed else count
                values[unit] += value
                values[f'{unit}.{family}'] += value
                values[f'{unit}.{op}.{family}'] += value
        for name, value in values.items():
            rows[phase, node, name] = value
        total.update(values)
    for name, value in total.items():
        rows[phase, 'all', name] = value


def distribution(rows, phase, counts):
    for node, count in counts.items():
        rows[phase, node, 'actors'] = count
    rows[phase, 'all', 'actors'] = sum(counts.values())


def rest(rows, nodes, owners, seconds):
    # Each counter spans two scrapes of its own node, including time
    # spent scraping the other nodes in between.
    start, end_times = {}, {}
    before = sample(nodes, owners, start)
    cpu = {n.name: usage(n.child.pid)[0] for n in nodes}
    sleep(seconds)
    for n in nodes:
        end, rss = usage(n.child.pid)
        rows['rest', n.name, 'cpu_s'] = end - cpu[n.name]
        rows['rest', n.name, 'rss_bytes'] = rss
    after = sample(nodes, owners, end_times)
    elapsed = {name: end_times[name] - at for name, at in start.items()}
    for name, duration in elapsed.items():
        rows['rest', name, 'seconds'] = duration
    for key in ('cpu_s', 'rss_bytes'):
        rows['rest', 'all', key] = sum(rows['rest', n.name, key] for n in nodes)
    rows['rest', 'all', 'seconds'] = sum(elapsed.values()) / len(nodes)
    distribution(rows, 'rest', Counter(owners))
    bucket(rows, 'rest', before, after, elapsed)


def p99(values):
    return sorted(values)[math.ceil(.99 * len(values)) - 1]


def load(rows, nodes, owners, acks, pool, seconds):
    size, hot = len(nodes), min(100, len(acks))

    def write(node, actor, token, due):
        owner, _ = node.request(actor, token)
        return node.name, actor, token, owner, monotonic(), due

    start = monotonic()
    pending = []
    for i in range(hot * seconds):
        turn, actor = divmod(i, hot)
        node = nodes[(actor + actor // size + turn) % size]
        due = start + i / hot
        sleep(max(0, due - monotonic()))
        pending.append(pool.submit(write, node, actor, len(acks) + i, due))

    latencies = {n.name: [] for n in nodes}
    latencies['all'] = []
    forwards = Counter()
    last = start
    for future in pending:
        entry, actor, token, owner, done, due = future.result()
        last = max(last, done)
        ms = (done - due) * 1000
        acks[actor].append(token)
        owners[actor] = owner
        for key in (entry, 'all'):
            latencies[key].append(ms)
            forwards[key] += owner != entry

    elapsed = max(seconds, last - start)
    rows['load', 'all', 'seconds'] = elapsed
    rows['load', 'all', 'writes_s'] = len(pending) / elapsed
    rows['load', 'all', 'target_writes_s'] = hot
    rows['load', 'all', 'target_met'] = int(last <= start + seconds)
    for key, times in latencies.items():
        rows['load', key, 'writes'] = len(times)
        rows['load', key, 'forwarded'] = forwards[key]
        rows['load', key, 'forward_share'] = forwards[key] / len(times)
        rows['load', key, 'p50_ms'] = median(times)
        rows['load', key, 'p99_ms'] = p99(times)


def takeover(rows, nodes, owners, acks):
    victim, *live = nodes
    lost = [i for i, owner in enumerate(owners) if owner == victim.name]
    before = sample(nodes, owners)
    del before[victim.name]
    start = monotonic()
    victim.child.kill()
    if victim.child.wait() != -signal.SIGKILL:
        raise RuntimeError('node did not die by SIGKILL')

    def recover(i):
        actor = lost[i]
        node = live[i % len(live)]
        # Stagger the first probes. A kept GET can wait 25 s. Give every
        # actor its own outstanding read so none queues behind such a wait.
        sleep(max(0, start + i * .005 - monotonic()))
        while monotonic() - start < 60:
            answer = node.request(actor)
            if answer is not None:
                owner, body = answer
                check_tokens(actor, acks[actor], node.name, body)
                return owner, monotonic() - start
            sleep(.5)
        raise TimeoutError(f'actor {actor} did not recover')

    with workers(live, len(lost)) as readers:
        recovered = list(readers.map(recover, range(len(lost))))
    for actor, (owner, seconds) in zip(lost, recovered):
        owners[actor] = owner
        rows['takeover', owner, f'actor_{actor}_s'] = seconds
    after = sample(live, owners)
    bucket(rows, 'takeover', before, after)
    distribution(rows, 'takeover', Counter(owners))
    times = [seconds for _, seconds in recovered]
    rows['takeover', 'all', 'median_s'] = median(times)
    rows['takeover', 'all', 'p99_s'] = p99(times)
    rows['takeover', 'all', 'worst_s'] = max(times)


def restart(rows, nodes, acks, pool, watch):
    start = monotonic()
    pool.submit(nodes[0].start).result()
    ready = monotonic()
    rows['restart', nodes[0].name, 'ready_s'] = ready - start
    while True:
        counts = {n.name: n.sample()[0] for n in nodes}
        now = monotonic()
        even = (now - ready <= watch and sum(counts.values()) == len(acks)
                and max(counts.values()) - min(counts.values()) <= 1)
        if even:
            rows['restart', 'all', 'spread_s'] = now - start
            break
        if now - ready >= watch:
            break
        sleep(min(.5, ready + watch - now))
    rows['restart', 'all', 'watched_s'] = now - ready
    rows['restart', 'all', 'even'] = int(even)
    distribution(rows, 'restart', counts)

    def verify(actor):
        replies = {}
        for node in nodes[:2]:
            answer = node.request(actor)
            if answer is None:
                raise RuntimeError(f'actor {actor} unavailable through {node.name}')
            replies[node.name] = answer[1]
        check(actor, acks[actor], replies)

    list(pool.map(verify, range(len(acks))))


def run(args, size):
    rows = {}
    # Do not inherit credentials, endpoint overrides or proxy settings.
    env = {**idle.fixture_env(args.endpoint), 'RAYON_NUM_THREADS': '2', 'WASMKEEP_OPERATOR': 'bench'}
    with tempfile.TemporaryDirectory(prefix='nodes-') as temp:
        root = Path(temp)
        name = 'nodes-' + secrets.token_hex(8)
        bucket = f's3://{name}'
        idle.http(f'{args.endpoint}/{name}', 'PUT')
        subprocess.run([CLI, 'deploy', '--no-project', '--app', 'bench/nodes', '--bucket', bucket,
                        '--actor', f'ledger={LEDGER}', '--access', 'ledger=open'],
                       env=env, check=True, stdout=subprocess.DEVNULL, timeout=60)
        nodes = [Node(name, root, bucket, env) for name in 'abcdefghi'[:size]]
        acks = [[] for _ in range(args.actors)]

        def create(actor):
            node = nodes[actor % size]
            owner, _ = node.request(actor, actor)
            if owner != node.name:
                raise RuntimeError(f'actor {actor} placed on {owner}, expected {node.name}')
            acks[actor].append(actor)
            return owner

        try:
            with workers(nodes, 16) as pool:
                list(pool.map(Node.start, nodes))
                owners = list(pool.map(create, range(args.actors)))
                rest(rows, nodes, owners, 3 if args.smoke else 60)
                load(rows, nodes, owners, acks, pool, 3 if args.smoke else 18)
                takeover(rows, nodes, owners, acks)
                restart(rows, nodes, acks, pool, 1 if args.smoke else 12)
        finally:
            idle.stop([n.child for n in nodes if n.child is not None], timeout=3)
    return rows


def table(results):
    lines = ['N  actors  req/s node/all  RSS MiB node/all  CPU s node/all  fwd%  writes/s (*below target)  p50/p99 ms  '
             'takeover med/p99/max s  ready/spread s']
    for size, rows in sorted(results.items()):
        def pair(name, scale=1):
            total = rows['rest', 'all', name] / scale
            return '/'.join(f'{x:.2f}' for x in (total / size, total))

        def times(phase, *names):
            return '/'.join(f'{rows[phase, "all", name]:.2f}' for name in names)

        rate = times('load', 'writes_s') + ('' if rows['load', 'all', 'target_met'] else '*')
        spread = rows.get(('restart', 'all', 'spread_s'))
        lines.append(f'{size}  {rows["rest", "all", "actors"]:6}  {pair("requests_s"):>14}  '
                     f'{pair("rss_bytes", 2**20):>16}  {pair("cpu_s"):>14}  '
                     f'{rows["load", "all", "forward_share"] * 100:4.1f}  {rate}  '
                     f'{times("load", "p50_ms", "p99_ms"):>10}  '
                     f'{times("takeover", "median_s", "p99_s", "worst_s"):>22}  '
                     f'{rows["restart", "a", "ready_s"]:.2f}/'
                     + ('-' if spread is None else f'{spread:.2f}'))
    return '\n'.join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--endpoint', required=True, type=endpoint)
    parser.add_argument('--output', required=True)
    parser.add_argument('--sizes', default='3,6,9', help='comma-separated node counts, 2 to 9')
    parser.add_argument('--actors', type=int, default=900, help='actors per cluster (default 900)')
    parser.add_argument('--smoke', action='store_true', help='2 and 3 nodes, 20 actors, short phases')
    args = parser.parse_args()
    if args.smoke:
        args.sizes, args.actors = '2,3', 20
    if not re.fullmatch('[2-9](,[2-9])*', args.sizes):
        parser.error('use --sizes 3,6,9 or other sizes from 2 to 9')
    sizes = list(map(int, args.sizes.split(',')))
    if len(set(sizes)) != len(sizes) or args.actors < max(sizes):
        parser.error('use distinct sizes and at least one actor per node')

    # Nothing is published until the last read of the last size passes.
    results = {size: run(args, size) for size in sizes}
    summary = table(results)
    with open(args.output, 'w', newline='') as output:
        writer = csv.writer(output)
        writer.writerow(['size', 'phase', 'node', 'name', 'value'])
        for size, rows in results.items():
            for key, value in sorted(rows.items()):
                writer.writerow([size, *key, value])
    print(summary)


if __name__ == '__main__':
    main()
