#!/usr/bin/env python3
"""Three local nodes at rest; count every bucket request by node, key and
status, at each number of apps, and show how they grow with it.

Build wasmkeep and examples/counter first. Start the existing moto test fixture
(e.g. uvx --from 'moto[server]==5.2.5' moto_server -H 127.0.0.1 -p 5055).
Run: python3 bench/idle-requests.py --endpoint http://127.0.0.1:5055 \
  --wasm examples/counter/target/wasm32-wasip2/release/counter.wasm \
  --output bench/results/DATE-COMMIT-idle-bucket-requests.csv
No remote endpoints or credentials are accepted. No actor traffic is generated.
One model (`model`) says every request each process sends and how often. A
request it does not have fails the run, and so does a key asked for more than
10% off its rate, or one request a loop for the slow ones: a change of what a
node asks for at rest changes the model with it.
Every request is read by key family, from the wire and from the server's
`family` label; the two must agree, and none may be `other`.
The CSV contains exact key/status counts (`wire`), separate summed server
metrics (`metric`) and the model's own figure (`model`): three views of the
same requests, never added. not_found is a subset of GET. Startup is excluded.
The table printed last is requests a second of one process, the mean of three.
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
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit, parse_qs
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import own_port  # noqa: E402


def fixture_env(endpoint):
    return {'AWS_ACCESS_KEY_ID': 'test', 'AWS_SECRET_ACCESS_KEY': 'test',
            'AWS_REGION': 'us-east-1', 'AWS_ALLOW_HTTP': 'true', 'AWS_ENDPOINT': endpoint,
            'TOKIO_WORKER_THREADS': '2'}


def stop(children, timeout=10):
    for child in children:
        child.terminate()
    for child in children:
        try:
            child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def http(url, method='GET', host=None):
    request = urllib.request.Request(url, method=method,
                                     headers={'Host': host} if host else {})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5) as r:
        return r.read().decode()


def metrics(addr):
    """The node's bucket requests by (operation, family, status)."""
    return bucket_requests(http(f'http://{addr}/metrics'))


def bucket_requests(page):
    result = Counter()
    for labels, value in re.findall(r'^wasmkeep_bucket_requests_total\{([^}]*)\} (\d+)$',
                                    page, re.M):
        label = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        result[label['operation'], label['family'], label['status']] += int(value)
    if not result:
        raise RuntimeError('no bucket metrics')
    return result


# The server's `family` label (crates/wasmkeep-server/src/counted_store.rs);
# scripts/test_idle_requests.py checks this copy against its table.
FAMILIES = ('nodes', 'control', 'formats', 'usage', 'apps', 'assets', 'wal', 'snapshot', 'history',
            'owners', 'leases', 'alarms', 'moves', 'deletes', 'restores', 'ended', 'blobs',
            'other')
STATE = {'owners': 'owners', 'leases': 'leases', 'alarms': 'alarms', 'moves': 'moves',
         'deletes': 'deletes', 'restores': 'restores', 'ended': 'ended', 'blobs': 'blobs',
         'blob-usage': 'blobs', 'blob-sweeps': 'blobs'}


def key_family(key):
    parts = key.split('/')
    while parts and parts[0] not in ('state', 'apps', 'nodes', 'control', 'formats', 'usage'):
        parts.pop(0)
    root, rest = (parts[0], parts[1:]) if parts else (None, [])
    at = lambda i: rest[i] if len(rest) > i else None
    if root in ('nodes', 'control', 'formats', 'usage'):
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


# Seconds between two of the same request, at the default settings.
PERIOD = 3    # heartbeats, the cluster's and the app's change markers
RENEWAL = 2   # a node lease: a quarter of its ttl less its safety margin
LISTING = 30  # `nodes/`, every ten periods; each body is read again then
REMOVAL = 15  # `nodes/` again, by the app's lowest node: ttl plus grace
MINUTE = 60   # the app's pointers, the intents, the alarm index, the files

POINTERS = ('current', 'deleted', 'restoring', 'recreated', 'restored', 'secrets/current')


def model(apps, node):
    """What process `node` of three (`a`, the lowest, does the work of one
    node per app) sends at rest, its apps finalized at 0.17 or later:
    {(operation, key): (loops that send it, requests a second of them all)}.
    Every request must be here, and at this rate."""
    expected = {}
    # The daily usage sweep lists and reads membership once per process.
    daily = 1 / 86400
    if node == 'a':
        expected['list', 'usage/'] = 1, daily
        expected['head', 'nodes/a-0'] = 1, daily
    for app in range(apps):
        for peer in 'abc':
            # Per process: one round, one discovery, one usage sweep.
            expected['get', f'nodes/{peer}-{app}'] = 3, 1 / PERIOD + 1 / LISTING + daily
        expected['get', f'apps/idle/app{app}/changed'] = 1, 1 / PERIOD
        for pointer in POINTERS:
            expected['get', f'apps/idle/app{app}/{pointer}'] = 1, 1 / MINUTE
        expected['put', f'nodes/{node}-{app}'] = 1, 1 / RENEWAL
        expected['put', f'usage/idle/app{app}/'] = 1, 1 / 300
        state = f'state/idle/app{app}'
        expected['get', f'{state}/blob-usage'] = 1, 1 / MINUTE
        for prefix in ('moves', 'deletes', 'restores', 'alarms'):
            expected['list', f'{state}/{prefix}/'] = 1, 1 / MINUTE
        if node == 'a':
            expected['list', f'{state}/blob-sweeps/'] = 1, 1 / MINUTE
    expected['get', 'control/changed'] = 1, 1 / PERIOD
    expected['list', 'control/drain/'] = 1, 1 / MINUTE
    removals = 1 / REMOVAL if node == 'a' else 0
    expected['list', 'nodes/'] = 2 + int(node == 'a'), 1 / LISTING + removals + daily
    return expected


def check_model(counts, apps, node, elapsed):
    """Fail on a request the model does not have, or on a key asked for more
    or less than it says: by more than 10%, and than one request of each of
    its loops (a window catches a slow loop once more or once less by where
    it starts)."""
    expected = model(apps, node)
    measured = Counter()
    for (op, key, status), count in counts.items():
        if op == 'put' and key.startswith('usage/'):
            # The day and process start vary. Check the node and app before
            # summing all replacements of the same app.
            parts = key.split('/')
            if len(parts) == 5 and re.fullmatch(r'app[0-9]+', parts[2]):
                app = parts[2][3:]
                if (re.fullmatch(r'\d{4}-\d{2}-\d{2}', parts[3])
                        and re.fullmatch(rf'{node}-{app}-[0-9a-f]{{32}}', parts[4])):
                    key = '/'.join(parts[:3]) + '/'
        if (op, key) not in expected:
            raise AssertionError(f'unmodeled {op.upper()}: {key} ({count} in {elapsed:.0f} s)')
        if status != 200 and (op, status) != ('get', 404):
            raise AssertionError(f'unexpected {op.upper()} status: {key} {status}')
        measured[op, key] += count
    for (op, key), (loops, rate) in expected.items():
        share = rate * elapsed
        if abs(measured[op, key] - share) > max(share * .10, loops) + 1e-6:
            raise AssertionError(f'{op.upper()} {key}: {measured[op, key]} in {elapsed:.0f} s, '
                                 f'model {share:.1f}')


def model_rates(apps, node):
    """The model's requests a second, by operation and key family."""
    rates = Counter()
    for (op, key), (_, rate) in model(apps, node).items():
        rates[op, key_family(key)] += rate
    return rates


def growth(rows):
    """The table of `rows` ({apps: (operation, family) requests a second of
    one process}): each number of apps, and what each app more adds."""
    columns = [('GET nodes', lambda r: r['get', 'nodes']),
               ('other GET', lambda r: sum(v for (op, f), v in r.items() if op == 'get' and f != 'nodes')),
               ('PUT', lambda r: sum(v for (op, _), v in r.items() if op == 'put')),
               ('LIST', lambda r: sum(v for (op, _), v in r.items() if op == 'list')),
               ('HEAD', lambda r: r['head', 'nodes']),
               ('all', lambda r: sum(r.values()))]
    lines = ['| Apps | ' + ' | '.join(name for name, _ in columns) + ' | each app more |',
             '| --- |' + ' --- |' * (len(columns) + 1)]
    before = None
    for apps in sorted(rows):
        values = [read(rows[apps]) for _, read in columns]
        more = '' if before is None else f'+{(values[-1] - before[1]) / (apps - before[0]):.2f}'
        lines.append(f'| {apps} | ' + ' | '.join(f'{v:.2f}' for v in values) + f' | {more} |')
        before = apps, values[-1]
    return '\n'.join(lines)


class Proxy(ThreadingHTTPServer):
    # A single heartbeat round can open 32 connections at once. A
    # five-connection backlog can stall discovery past its fallback.
    request_queue_size = 128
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
    p.add_argument('--apps', type=lambda v: [int(n) for n in v.split(',')], default=[1, 2, 5, 10],
                   help='how many apps each process serves, one run each')
    args = p.parse_args()
    endpoint = urlsplit(args.endpoint)
    if endpoint.scheme != 'http' or endpoint.hostname != '127.0.0.1' or endpoint.path not in ('', '/'):
        p.error('endpoint must be an HTTP loopback fixture')
    if args.seconds < 60 or args.seconds % 60 or args.warmup < 30 or args.seconds + args.warmup >= 3500:
        p.error('use whole-minute windows and at least 30 seconds warmup; total must be below 3500 seconds (hourly maintenance excluded)')
    binary, wasm = str(Path(args.binary).resolve()), str(Path(args.wasm).resolve())
    env = {**os.environ, **fixture_env(args.endpoint)}
    env.pop('AWS_SESSION_TOKEN', None)
    commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
    grown = {}
    with open(args.output, 'w', newline='') as output:
        writer = csv.writer(output)
        writer.writerow(['commit', 'apps', 'node', 'seconds', 'source', 'operation', 'key', 'family', 'status', 'count', 'per_s'])
        for apps in args.apps:
            with tempfile.TemporaryDirectory(prefix='idle-requests-') as temp:
                root = Path(temp)
                bucket = root.name
                http(f'{args.endpoint}/{bucket}', 'PUT')
                children, proxies, logs, addrs = {}, [], [], []
                try:
                    for app in range(apps):
                        project = root / f'app{app}.toml'
                        project.write_text(f'[app]\ntenant="idle"\nname="app{app}"\n[classes.counter]\ncomponent={json.dumps(wasm)}\naccess="open"\n')
                        subprocess.run([binary, 'deploy', '--project', str(project), '--bucket', f's3://{bucket}'],
                                       env=env, check=True, stdout=subprocess.DEVNULL)

                    def spawn(node, proxy):
                        public, cluster = own_port.picked(), own_port.picked()
                        config = root / f'{node}.toml'
                        config.write_text(f'[process]\nid="{node}"\ndata-dir={json.dumps(str(root / node))}\n'
                            f'[listen]\npublic="{public}"\npublic-advertise="http://{public}"\n'
                            f'cluster="{cluster}"\ncluster-advertise="https://{cluster}"\nmetrics="127.0.0.1:0"\n' +
                            ''.join(f'[[app]]\nname="idle/app{i}"\nnode-id="{node}-{i}"\nhostnames=["app{i}.test"]\n' for i in range(apps)))
                        log = (root / f'{node}.log').open('w+')
                        logs.append(log)
                        children[node] = subprocess.Popen([binary, 'serve', '--node-file', str(config),
                            '--bucket', f's3://{bucket}'], env={**env, 'AWS_ENDPOINT': f'http://127.0.0.1:{proxy.server_port}'},
                            stdout=log, stderr=log)
                        return children[node]

                    for node in 'abc':
                        proxy = Proxy(endpoint)
                        proxies.append(proxy)
                        threading.Thread(target=proxy.serve_forever, daemon=True).start()
                        spawn(node, proxy)
                    # Started together, then each waited for; one that found
                    # a port taken is started again.
                    for node, proxy in zip('abc', proxies):
                        started = iter([children[node]])
                        _, public, metric = own_port.start(
                            lambda: next(started, None) or spawn(node, proxy), root / f'{node}.log', 60)
                        addrs.append((public, metric))
                    deadline = time.monotonic() + 60
                    for public, _ in addrs:
                        for i in range(apps):
                            while True:
                                if any(c.poll() is not None for c in children.values()):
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
                    if any(c.poll() is not None for c in children.values()):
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
                        for (op, family), rate in sorted(model_rates(apps, node).items()):
                            writer.writerow([commit, apps, node, f'{elapsed:.6f}', 'model', op, '', family, '', f'{rate * elapsed:.1f}', f'{rate:.6f}'])
                        output.flush()
                        check_model(wire, apps, node, elapsed)
                        for (op, family, _), count in by_family(wire).items():
                            grown.setdefault(apps, Counter())[op, family] += count / elapsed / 3
                    output.flush()
                except BaseException:
                    for log in logs:
                        log.flush()
                        log.seek(0)
                        print(log.read()[-6000:])
                    raise
                finally:
                    stop(children.values())
                    for proxy in proxies:
                        proxy.shutdown()
                        proxy.server_close()
                    for log in logs:
                        log.close()
    print(f'\nRequests a second of one process, at {commit[:8]}:\n{growth(grown)}')


if __name__ == '__main__':
    main()
