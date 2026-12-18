#!/usr/bin/env python3
"""Three local nodes at rest; count every bucket request by node, key and status.

Build wasmkeep and examples/counter first. Start the existing moto test fixture
(e.g. uvx --from 'moto[server]==5.2.5' moto_server -H 127.0.0.1 -p 5055).
Run: python3 bench/idle-requests.py --endpoint http://127.0.0.1:5055 \
  --wasm examples/counter/target/wasm32-wasip2/release/counter.wasm \
  --output bench/results/DATE-COMMIT-idle-bucket-requests.csv
No remote endpoints or credentials are accepted. No actor traffic is generated.
Each GET source must be within 10% of the model (unknown keys fail); a read
once a minute, within one read per key of its share of the window.
Peer bodies (`nodes/*`) are read once a period, and again at each listing of
`nodes/` (every ten periods), either by each app's runtime or once by the
process: the harness accepts both, the same number of reads for every body,
and writes the number of readers it measured (a `model` row).
Every request is read by key family, from the wire and from the server's
`family` label; the two must agree, and none may be `other`.
The CSV contains exact key/status counts and separate summed server metrics;
not_found is a subset of GET, never added to it. Startup is excluded.
"""
import argparse
from collections import Counter
import csv
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlsplit, parse_qs
import urllib.request


def address():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return f'127.0.0.1:{sock.getsockname()[1]}'


def http(url, method='GET', host=None):
    request = urllib.request.Request(url, method=method,
                                     headers={'Host': host} if host else {})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5) as r:
        return r.read().decode()


def metrics(addr):
    """The node's bucket requests by (operation, family, status)."""
    result = Counter()
    for labels, value in re.findall(r'^wasmkeep_bucket_requests_total\{([^}]*)\} (\d+)$',
                                    http(f'http://{addr}/metrics'), re.M):
        label = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        result[label['operation'], label['family'], label['status']] += int(value)
    if not result:
        raise RuntimeError('no bucket metrics')
    return result


# The server's `family` label (crates/wasmkeep-server/src/counted_store.rs);
# scripts/test_idle_requests.py checks this copy against its table.
FAMILIES = ('nodes', 'control', 'formats', 'apps', 'assets', 'wal', 'snapshot', 'history',
            'owners', 'leases', 'alarms', 'moves', 'deletes', 'restores', 'ended', 'blobs',
            'other')
STATE = {'owners': 'owners', 'leases': 'leases', 'alarms': 'alarms', 'moves': 'moves',
         'deletes': 'deletes', 'restores': 'restores', 'ended': 'ended', 'blobs': 'blobs',
         'blob-usage': 'blobs', 'blob-sweeps': 'blobs'}


def key_family(key):
    parts = key.split('/')
    while parts and parts[0] not in ('state', 'apps', 'nodes', 'control', 'formats'):
        parts.pop(0)
    root, rest = (parts[0], parts[1:]) if parts else (None, [])
    at = lambda i: rest[i] if len(rest) > i else None
    if root in ('nodes', 'control', 'formats'):
        return root
    if root == 'apps':
        return 'assets' if at(2) == '_assets' else 'apps'
    if root == 'state':
        if at(2) == 'actors':
            return {'wal': 'wal', 'snapshot': 'snapshot'}.get(at(5), 'history')
        return STATE.get(at(2), 'other')
    return 'other'


def wire_status(code):
    if 200 <= code < 300:
        return 'ok'
    return {404: 'not_found', 304: 'precondition', 409: 'precondition',
            412: 'precondition'}.get(code, 'error')


def by_family(counts):
    """Wire counts (operation, key, HTTP status) as (operation, family, status)."""
    result = Counter()
    for (op, key, code), count in counts.items():
        result[op, key_family(key), wire_status(code)] += count
    return result


def check_families(wire, metric, allowance=10):
    """Fail when the server attributed a request to `other`, or when the
    wire and the server's label disagree on a family by more than the
    snapshots' boundary allowance."""
    wire = by_family(wire)
    for (op, family, status), count in sorted(metric.items()):
        if family == 'other' and count:
            raise AssertionError(f'{count} {op} {status} attributed to no family (other)')
    for op, family, status in sorted(set(wire) | {k for k, v in metric.items() if v}):
        if abs(wire[op, family, status] - metric[op, family, status]) > allowance:
            raise AssertionError(f'{op} {family} {status}: wire {wire[op, family, status]}, '
                                 f'metric {metric[op, family, status]}')


PERIOD = 3  # seconds: the default heartbeat and pointer period
# A reader's scheduled listing of `nodes/` every this many periods reads each
# body (wasmkeep_cluster::membership::FULL_LISTING_EVERY): one read in
# eleven of a body comes with that listing.
LISTING_EVERY = 10
PEER_READS = 1 + 1 / LISTING_EVERY


def peer_reads_per_period(counts, apps, elapsed):
    """How many readers read each `nodes/<id>` body: `apps` when every
    app's runtime reads its peers itself, 1 when the process reads each
    once. Each reader reads every body once a period and again at each of
    its listings; every one of the 3 × apps bodies the same, within 10%."""
    reads = Counter()
    for (op, key, _), count in counts.items():
        if op == 'get' and key.startswith('nodes/'):
            reads[key] += count
    if len(reads) != 3 * apps:
        raise AssertionError(f'nodes: {len(reads)} bodies read, {3 * apps} expected')
    per_period = {key: count * PERIOD / elapsed for key, count in reads.items()}
    for k in sorted({1, apps}):
        if all(abs(r / (k * PEER_READS) - 1) <= .10 for r in per_period.values()):
            return k
    raise AssertionError(f'nodes: reads a period {sorted(per_period.items())}, '
                         f'expected each {PEER_READS:.2f} or {apps * PEER_READS:.2f}')


# Reads made once a minute per app, by key. A window of a few minutes
# catches each once more or once fewer by where it starts (its phase), far
# more than 10%: each key is checked within one read of the window's
# share instead.
MINUTE_READS = {'blob-usage': lambda apps: [f'state/idle/app{i}/blob-usage' for i in range(apps)]}


def check_get_model(counts, apps, elapsed):
    """Fail on an unaccounted GET or a source outside 10% of its cadence
    (a minute read: outside one read of its window, per key)."""
    peers = peer_reads_per_period(counts, apps, elapsed)
    expected = {'nodes': peers * PEER_READS * 3 * apps / PERIOD, 'control/changed': apps / PERIOD,
                'blob-usage': apps / 60}
    expected.update({key: apps / PERIOD for key in
                     ('current', 'deleted', 'restoring', 'recreated', 'restored', 'secrets/current')})
    measured = Counter()
    by_key = Counter()
    for (op, key, status), count in counts.items():
        if op != 'get':
            continue
        if status not in (200, 404):
            raise AssertionError(f'unexpected GET status: {key} {status}')
        if key.startswith('nodes/'):
            source = 'nodes'
        elif key.startswith('state/idle/') and key.split('/')[-1] == 'blob-usage':
            source = 'blob-usage'
        elif key.startswith('apps/idle/'):
            source = '/'.join(key.split('/')[3:])
        else:
            source = key
        if source not in expected:
            raise AssertionError(f'unmodeled GET: {key}')
        measured[source] += count / elapsed
        by_key[key] += count
    for source, keys in MINUTE_READS.items():
        share = round(elapsed / 60)
        for key in keys(apps):
            if abs(by_key[key] - share) > 1:
                raise AssertionError(f'{key}: {by_key[key]} reads in {elapsed:.0f} s, '
                                     f'model {share} (one more or fewer by phase)')
    for source, rate in expected.items():
        if source in MINUTE_READS:
            continue
        if abs(measured[source] / rate - 1) > .10:
            raise AssertionError(f'{source}: measured {measured[source]:.6f}, model {rate:.6f}')
    return measured


class Proxy(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, endpoint):
        self.endpoint = endpoint
        self.counts = Counter()
        self.lock = threading.Lock()
        super().__init__(('127.0.0.1', 0), Handler)

    def snapshot(self):
        with self.lock:
            return self.counts.copy()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        if self.headers.get('Transfer-Encoding') == 'chunked':
            chunks = []
            while size := int(self.rfile.readline().split(b';')[0], 16):
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)
            while self.rfile.readline() != b'\r\n':
                pass
            body = b''.join(chunks)
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ('transfer-encoding', 'connection', 'content-length')}
        headers['Content-Length'] = str(len(body))
        conn = HTTPConnection(self.server.endpoint.hostname,
                                          self.server.endpoint.port, timeout=10)
        try:
            conn.request(self.command, self.path, body, headers)
            response = conn.getresponse()
            data = response.read()
            path = urlsplit(self.path)
            query = parse_qs(path.query)
            op = 'list' if self.command == 'GET' and 'list-type' in query else self.command.lower()
            key = query.get('prefix', [path.path.split('/', 2)[-1]])[0] if op == 'list' else path.path.split('/', 2)[-1]
            with self.server.lock:
                self.server.counts[op, key, response.status] += 1
            self.send_response(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ('transfer-encoding', 'connection', 'content-length', 'server', 'date'):
                    self.send_header(key, value)
            length = response.getheader('Content-Length', '0') if self.command == 'HEAD' else str(len(data))
            self.send_header('Content-Length', length)
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(data)
        finally:
            conn.close()

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--endpoint', required=True)
    p.add_argument('--binary', default='target/debug/wasmkeep')
    p.add_argument('--wasm', required=True)
    p.add_argument('--output', required=True)
    p.add_argument('--seconds', type=int, default=120)
    p.add_argument('--warmup', type=int, default=40)
    args = p.parse_args()
    endpoint = urlsplit(args.endpoint)
    if endpoint.scheme != 'http' or endpoint.hostname != '127.0.0.1' or endpoint.path not in ('', '/'):
        p.error('endpoint must be an HTTP loopback fixture')
    if args.seconds < 60 or args.seconds % 60 or args.warmup < 30 or args.seconds + args.warmup >= 3500:
        p.error('use whole-minute windows and at least 30 seconds warmup; total must be below 3500 seconds (hourly maintenance excluded)')
    binary, wasm = str(Path(args.binary).resolve()), str(Path(args.wasm).resolve())
    env = {**os.environ, 'AWS_ACCESS_KEY_ID': 'test', 'AWS_SECRET_ACCESS_KEY': 'test',
           'AWS_REGION': 'us-east-1', 'AWS_ALLOW_HTTP': 'true', 'AWS_ENDPOINT': args.endpoint,
           'TOKIO_WORKER_THREADS': '2'}
    env.pop('AWS_SESSION_TOKEN', None)
    commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
    with open(args.output, 'w', newline='') as output:
        writer = csv.writer(output)
        writer.writerow(['commit', 'apps', 'node', 'seconds', 'source', 'operation', 'key', 'family', 'status', 'count', 'per_s'])
        for apps in (1, 2):
            with tempfile.TemporaryDirectory(prefix='idle-requests-') as temp:
                root = Path(temp)
                bucket = root.name
                http(f'{args.endpoint}/{bucket}', 'PUT')
                children, proxies, logs, addrs = [], [], [], []
                try:
                    for app in range(apps):
                        project = root / f'app{app}.toml'
                        project.write_text(f'[app]\ntenant="idle"\nname="app{app}"\n[classes.counter]\ncomponent={json.dumps(wasm)}\naccess="open"\n')
                        subprocess.run([binary, 'deploy', '--project', str(project), '--bucket', f's3://{bucket}'],
                                       env=env, check=True, stdout=subprocess.DEVNULL)
                    for node in 'abc':
                        proxy = Proxy(endpoint)
                        proxies.append(proxy)
                        threading.Thread(target=proxy.serve_forever, daemon=True).start()
                        public, cluster, metric = address(), address(), address()
                        addrs.append((public, metric))
                        config = root / f'{node}.toml'
                        config.write_text(f'[process]\nid="{node}"\ndata-dir={json.dumps(str(root / node))}\n'
                            f'[listen]\npublic="{public}"\npublic-advertise="http://{public}"\n'
                            f'cluster="{cluster}"\ncluster-advertise="https://{cluster}"\nmetrics="{metric}"\n' +
                            ''.join(f'[[app]]\nname="idle/app{i}"\nnode-id="{node}-{i}"\nhostnames=["app{i}.test"]\n' for i in range(apps)))
                        log = (root / f'{node}.log').open('w+')
                        logs.append(log)
                        children.append(subprocess.Popen([binary, 'serve', '--node-file', str(config),
                            '--bucket', f's3://{bucket}'], env={**env, 'AWS_ENDPOINT': f'http://127.0.0.1:{proxy.server_port}'},
                            stdout=log, stderr=log))
                    deadline = time.monotonic() + 60
                    for public, _ in addrs:
                        for i in range(apps):
                            while True:
                                if any(c.poll() is not None for c in children):
                                    raise RuntimeError('node exited')
                                try:
                                    http(f'http://{public}/_wasmkeep/ready', host=f'app{i}.test')
                                    break
                                except OSError:
                                    if time.monotonic() > deadline:
                                        raise RuntimeError('readiness timeout')
                                    time.sleep(.2)
                    print(f'{apps} app(s): warming for {args.warmup}s', flush=True)
                    time.sleep(args.warmup)
                    before_metrics = [metrics(m) for _, m in addrs]
                    before = [proxy.snapshot() for proxy in proxies]
                    start = time.monotonic()
                    print(f'{apps} app(s): measuring {args.seconds}s', flush=True)
                    time.sleep(args.seconds)
                    after = [proxy.snapshot() for proxy in proxies]
                    elapsed = time.monotonic() - start
                    after_metrics = [metrics(m) for _, m in addrs]
                    if any(c.poll() is not None for c in children):
                        raise RuntimeError('node exited during window')
                    for n, node in enumerate('abc'):
                        wire, metric = after[n] - before[n], after_metrics[n] - before_metrics[n]
                        for (op, key, status), count in sorted(wire.items()):
                            writer.writerow([commit, apps, node, f'{elapsed:.6f}', 'wire', op, key, key_family(key), status, count, f'{count / elapsed:.6f}'])
                        for (op, family, status), count in sorted(metric.items()):
                            writer.writerow([commit, apps, node, f'{elapsed:.6f}', 'metric', op, '', family, status, count, f'{count / elapsed:.6f}'])
                        get_count = sum(c for (op, _, _), c in wire.items() if op == 'get')
                        metric_get = sum(c for (op, _, _), c in metric.items() if op == 'get')
                        print(f'  {node}: {get_count / elapsed:.4f} GET/s; wire={get_count}, metrics={metric_get}', flush=True)
                        check_families(wire, metric)
                        check_get_model(wire, apps, elapsed)
                        peers = peer_reads_per_period(wire, apps, elapsed)
                        print(f'  {node}: each peer body read by {peers} reader(s)', flush=True)
                        writer.writerow([commit, apps, node, f'{elapsed:.6f}', 'model', 'get', 'nodes/', 'nodes', 'readers', peers, ''])
                    output.flush()
                except BaseException:
                    for log in logs:
                        log.flush()
                        log.seek(0)
                        print(log.read()[-6000:])
                    raise
                finally:
                    for child in children:
                        child.terminate()
                    for child in children:
                        try:
                            child.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait()
                    for proxy in proxies:
                        proxy.shutdown()
                        proxy.server_close()
                    for log in logs:
                        log.close()


if __name__ == '__main__':
    main()
