#!/usr/bin/env python3
"""How long a node of three takes from its start to `ready`, and whether a peer's
request to it is refused right after.

Three nodes on this machine over mutual TLS serve one deployed app, against moto
behind a proxy that holds every request to the bucket back by --delay-ms. One node is
stopped cleanly and started again --down-s later, --restarts times. Each time: the
seconds from the start of its process to its first `ready`; and at once, for a second,
requests through both peers for an actor it holds, none sent twice (`refused`: those
not answered 200).

  uvx --from 'moto[server]==5.2.5' moto_server -H 127.0.0.1 -p 5055
  python3 bench/restart.py --endpoint http://127.0.0.1:5055 \\
    --node NAME=BINARY --peers NAME=BINARY --wasm counter.wasm --output FILE.csv
"""
import argparse
import csv
from http.client import HTTPConnection
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def pump(source, sink, delay):
    """Passes bytes on, each `delay` seconds after it came, however many come."""
    try:
        while data := source.recv(65536):
            time.sleep(delay)
            sink.sendall(data)
    except OSError:
        pass
    for s in (source, sink):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def proxy(target, delay):
    """A port that passes to `target`, what goes there `delay` seconds late."""
    listener = socket.create_server(('127.0.0.1', 0), backlog=512)

    def serve():
        while True:
            client, _ = listener.accept()
            server = socket.create_connection(target)
            for s in (client, server):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=pump, args=(client, server, delay), daemon=True).start()
            threading.Thread(target=pump, args=(server, client, 0), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()
    return listener.getsockname()[1]


def ask(port, method, path):
    connection = HTTPConnection('127.0.0.1', port, timeout=30)
    try:
        connection.request(method, '/' + path)
        response = connection.getresponse()
        return response.status, response.read().decode(errors='replace').strip()
    finally:
        connection.close()


class Node:
    def __init__(self, root, name, bucket, env):
        self.name, self.bucket, self.env = name, bucket, env
        self.port, self.cluster = free_port(), free_port()
        self.dir, self.log = root / name, root / f'{name}.log'
        self.process = None

    def start(self, binary):
        self.began = time.monotonic()
        with self.log.open('a') as log:
            self.process = subprocess.Popen(
                [binary, 'serve', '--app', 't/counter', '--bucket', self.bucket,
                 '--node-id', self.name, '--data-dir', self.dir / 'data',
                 '--cache-dir', self.dir / 'cache',
                 '--listen', f'127.0.0.1:{self.port}',
                 '--advertise', f'http://127.0.0.1:{self.port}',
                 '--cluster-listen', f'127.0.0.1:{self.cluster}',
                 '--cluster-advertise', f'https://127.0.0.1:{self.cluster}'],
                env=self.env, stdout=log, stderr=log)

    def ready(self, limit=90):
        while True:
            if self.process.poll() is not None:
                raise RuntimeError(f'{self.name} ended: {self.log.read_text()[-2000:]}')
            try:
                if ask(self.port, 'GET', '_wasmkeep/ready')[0] == 200:
                    return time.monotonic() - self.began
            except OSError:
                pass
            if time.monotonic() - self.began > limit:
                raise RuntimeError(f'{self.name} is not ready: {self.log.read_text()[-2000:]}')
            time.sleep(0.01)

    def stop(self):
        self.process.terminate()
        self.process.wait(60)


def after_ready(peers, path):
    """Requests through every peer for a second: how many, and those refused."""
    answers = []

    def through(peer):
        until = time.monotonic() + 1
        while time.monotonic() < until:
            answers.append((peer.name, *ask(peer.port, 'GET', path)))

    threads = [threading.Thread(target=through, args=(p,)) for p in peers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return len(answers), [a for a in answers if a[1] != 200]


def named(value):
    name, _, path = value.partition('=')
    return name, str(Path(path).resolve())


def run(args, writer):
    target = urlsplit(args.endpoint)
    if target.hostname not in ('127.0.0.1', 'localhost'):
        sys.exit('a local endpoint only')
    behind = proxy((target.hostname, target.port), args.delay_ms / 1000)
    env = {'PATH': os.environ['PATH'], 'AWS_ACCESS_KEY_ID': 'test', 'AWS_REGION': 'us-east-1',
           'AWS_SECRET_ACCESS_KEY': 'test', 'AWS_ALLOW_HTTP': 'true',
           'RUST_LOG': os.environ.get('RUST_LOG', 'wasmkeep=info,wasmkeep_server=info')}
    name = f'restart-{secrets.token_hex(4)}'
    connection = HTTPConnection(target.hostname, target.port, timeout=10)
    connection.request('PUT', '/' + name)
    if connection.getresponse().status != 200:
        sys.exit('the bucket could not be made')
    direct = {**env, 'AWS_ENDPOINT_URL': args.endpoint}
    slow = {**env, 'AWS_ENDPOINT_URL': f'http://127.0.0.1:{behind}'}
    bucket = f's3://{name}/x'
    label, binary = named(args.node)
    peers_label, peers_binary = named(args.peers)
    root = Path(tempfile.mkdtemp(prefix='wasmkeep-restart-'))
    nodes = [Node(root, n, bucket, slow) for n in 'abc']
    b, peers = nodes[1], [nodes[0], nodes[2]]
    try:
        subprocess.run([peers_binary, 'deploy', '--app', 't/counter', '--bucket', bucket,
                        '--actor', f'counter={Path(args.wasm).resolve()}'],
                       env=direct, check=True, stdout=subprocess.DEVNULL)
        for n in peers:
            n.start(peers_binary)
        b.start(binary)
        for n in nodes:
            n.ready()
        for i in range(args.restarts):
            time.sleep(4)
            b.stop()
            time.sleep(args.down_s)
            b.start(binary)
            took = b.ready()
            # Its own, from its first moment, then through the peers.
            path = f'actor/counter/on-b-{i}/'
            status, body = ask(b.port, 'GET', path)
            sent, refused = after_ready(peers, path)
            if status != 200:
                refused.append(('b', status, body))
            row = [label, peers_label, args.delay_ms, i + 1, f'{took:.3f}', sent + 1, len(refused)]
            writer.writerow(row)
            print(*row, *refused[:2], flush=True)
    finally:
        for n in nodes:
            if n.process and n.process.poll() is None:
                n.process.kill()
                n.process.wait()
        if args.keep_logs:
            for n in nodes:
                shutil.copy(n.log, Path(args.keep_logs) / f'{label}-{peers_label}-{n.name}.log')
        shutil.rmtree(root, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--endpoint', required=True)
    p.add_argument('--node', required=True, help='NAME=BINARY of the node restarted')
    p.add_argument('--peers', required=True, help='NAME=BINARY of the two others')
    p.add_argument('--wasm', required=True)
    p.add_argument('--delay-ms', type=int, default=90)
    p.add_argument('--down-s', type=float, default=16,
                   help='between the stop and the start: a node waits until the lease of the '
                        'one before it is 15 s old, whatever else it has to do')
    p.add_argument('--restarts', type=int, default=10)
    p.add_argument('--output', required=True, help='appended to')
    p.add_argument('--keep-logs', help='a directory')
    args = p.parse_args()
    new = not Path(args.output).exists()
    with open(args.output, 'a', newline='') as f:
        writer = csv.writer(f, lineterminator='\n')
        if new:
            writer.writerow(['node', 'peers', 'bucket_delay_ms', 'restart', 'ready_s',
                             'requests_after', 'refused'])
        run(args, writer)


if __name__ == '__main__':
    main()
