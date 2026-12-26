#!/usr/bin/env python3
"""What a front costs in each language: the todo app's front (examples/todo-front
and its translations), on one node, over the same Rust `todos` actor.

Each request gets a new instance of the front, so its language's start is in every
number. Two requests, one after another on one connection: `alone`, `/api`, which the
front answers itself, and `with a call`, `/api/todos`, for which it checks who asks and
calls one actor.
CPU is the front's own, from the node's metrics (`wasmkeep_front_cpu_seconds`): what
other processes do changes it a little, and the time of a request a lot.

Build the node in release mode (`cargo build --release -p wasmkeep-cli`),
examples/todo-front and the fronts to compare, each as its README says. One that is
not built is named and left out.
Run: python3 bench/fronts.py --output bench/results/DATE-COMMIT-fronts.csv
Local only: a node on 127.0.0.1 with a data directory of its own.
"""
import argparse
import csv
import http.client
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
TARGET = 'target/wasm32-wasip2/release'
FRONTS = {
    'Rust': f'examples/todo-front/front/{TARGET}/todo_front.wasm',
    'C': 'examples/c-todo-front/front.wasm',
    'Zig': 'examples/zig-todo-front/front.wasm',
    'Go (TinyGo)': 'examples/go-todo-front/front.wasm',
    'Go (standard)': 'examples/go-todo-front/front-std.wasm',
    'TypeScript (QuickJS)': 'examples/ts-todo-front/front.wasm',
    'TypeScript (StarlingMonkey)': 'examples/ts-todo-front/front-starlingmonkey.wasm',
    'Python': 'examples/py-todo-front/front.wasm',
}
TODOS = f'examples/todo-front/todos/{TARGET}/todo_todos.wasm'
TOKEN = '0123456789abcdef0123456789abcdef'
# As the results name them: a path there would pass for one of this machine.
REQUESTS = {'alone': '/api', 'with a call': '/api/todos'}
# As the results name them: a path there would pass for one of this machine.
REQUESTS = {'alone': '/api', 'with a call': '/api/todos'}


def listening(log, node):
    """The addresses that the node logs once it listens: the app's, then the metrics'."""
    for _ in range(1200):
        text = re.sub(r'\x1b\[[0-9;]*m', '', log.read_text())
        found = {kind: re.search(pattern, text) for kind, pattern in PORTS.items()}
        if all(found.values()):
            return [found[kind][1] for kind in PORTS]
        if node.poll() is not None:
            sys.exit(f'the node ended:\n{text[-2000:]}')
        time.sleep(0.1)
    sys.exit(f'the node never listened:\n{log.read_text()[-2000:]}')


PORTS = {
    'app': r' listening on http://(127\.0\.0\.1:\d+)',
    'metrics': r'metrics on http://(127\.0\.0\.1:\d+)',
}


def get(connection, path, headers=None):
    connection.request('GET', path, headers=headers or {})
    answer = connection.getresponse()
    return answer.status, answer.read().decode()


def cpu(connection):
    """The front's CPU so far: (seconds, requests)."""
    text = get(connection, '/metrics')[1]
    total = [sum(map(float, re.findall(rf'^wasmkeep_front_cpu_seconds_{part}(?:\{{[^}}]*\}})? (\S+)$', text, re.M)))
             for part in ('sum', 'count')]
    if not total[1]:
        sys.exit('no wasmkeep_front_cpu_seconds in the metrics')
    return total


def measure(node, front, requests):
    """{request: (CPU ms, median ms, p99 ms)} of one front."""
    with tempfile.TemporaryDirectory() as temp:
        env, log = Path(temp, 'front.env'), Path(temp, 'log')
        env.write_text(f'TOKENS=alice:{TOKEN}\n')
        env.chmod(0o600)
        with log.open('w') as out:
            process = subprocess.Popen(
                [node, 'serve', ROOT / front, '--actor', f'todos={ROOT / TODOS}', '--front-env', env,
                 '--listen', '127.0.0.1:0', '--metrics-listen', '127.0.0.1:0', '--data-dir', Path(temp, 'data')],
                stdout=out, stderr=out, env={**os.environ, 'RUST_LOG': 'info'})
        try:
            app, metrics = (http.client.HTTPConnection(a, timeout=60) for a in listening(log, process))
            auth, found = {'Authorization': f'Bearer {TOKEN}'}, {}
            for name, path in REQUESTS.items():
                for _ in range(20):
                    status, body = get(app, path, auth)
                    if status != 200:
                        sys.exit(f'{front} {path}: {status} {body}')
                before, times = cpu(metrics), []
                for _ in range(requests):
                    start = time.perf_counter()
                    get(app, path, auth)
                    times.append((time.perf_counter() - start) * 1000)
                after = cpu(metrics)
                if after[1] - before[1] != requests:
                    sys.exit(f'{front} {path}: {after[1] - before[1]} runs of the front for {requests} requests')
                times.sort()
                found[name] = ((after[0] - before[0]) * 1000 / requests, times[requests // 2], times[requests * 99 // 100])
            return found
        finally:
            process.terminate()
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--requests', type=int, default=1000)
    parser.add_argument('--node', default=ROOT / 'target/release/wasmkeep')
    args = parser.parse_args()
    version = subprocess.run([args.node, '--version'], capture_output=True, text=True, check=True).stdout.strip()
    rows = []
    for language, front in FRONTS.items():
        if not (ROOT / front).is_file():
            print(f'not built, left out: {language} ({front})')
            continue
        for request, (used, median, p99) in measure(args.node, front, args.requests).items():
            row = {'language': language, 'component_bytes': (ROOT / front).stat().st_size, 'request': request,
                   'requests': args.requests, 'front_cpu_ms_mean': f'{used:.3f}', 'request_ms_p50': f'{median:.2f}',
                   'request_ms_p99': f'{p99:.2f}', 'load_1m': f'{os.getloadavg()[0]:.1f}', 'cpus': os.cpu_count(),
                   'node': version}
            print(*row.values(), sep='\t')
            rows.append(row)
    with args.output.open('w', newline='') as out:
        writer = csv.DictWriter(out, rows[0], lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
