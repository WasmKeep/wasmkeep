#!/usr/bin/env python3
"""Compare the speed of two WasmKeep versions: bench/speed.py BEFORE AFTER

BEFORE and AFTER are folders. Each holds one version's `wasmkeep` and the
guests built with that version's SDK: hello.wasm, counter.wasm,
test_actor.wasm and wf_bench.wasm (bench/README.md says how to get them).
A version is measured with its own guests, as a part of every request runs
in the guest.

Both servers run at the same time, each on a port and in a folder of its
own. They get the same requests by turns, in rounds of half a second, so a
change of the machine's speed meets both. The judge is the server's CPU
time for one request (/proc, Linux only): other programs disturb it far less
than they disturb the time of an answer, which is printed beside it.

A case that costs more than --limit (10 %) is measured a second time. If it
does so again, the script names it and ends with 1. It says that something
became slower, not why, and bench/run.sh remains the source of every number
in the docs.
"""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import shutil
import socket
from statistics import median
import subprocess
import sys
import tempfile
from time import monotonic, perf_counter, sleep

GUESTS = ('hello', 'counter', 'test_actor', 'wf_bench')
# More than one page of a workflow's history (1,024 rows).
STEPS = 2000
TICK = os.sysconf('SC_CLK_TCK')
PAGE = os.sysconf('SC_PAGE_SIZE')


class Side:
    """One version: its server process and one connection to it."""

    def __init__(self, folder, scratch):
        self.folder = folder
        self.made = 0
        self.actor = 0.0
        binary = folder / 'wasmkeep'
        self.version = subprocess.run(
            [binary, '--version'], check=True, capture_output=True, text=True
        ).stdout.strip()
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0))
            self.port = s.getsockname()[1]
        scratch.mkdir()
        self.log = scratch / 'log'
        command = [binary, 'serve', folder / 'hello.wasm']
        for name, guest in (('counter', 'counter'), ('t', 'test_actor'), ('wf', 'wf_bench')):
            command += ['--actor', f'{name}={folder / guest}.wasm']
        command += ['--data-dir', scratch / 'data', '--cache-dir', scratch / 'cache']
        command += ['--listen', f'127.0.0.1:{self.port}']
        with self.log.open('wb') as log:
            self.process = subprocess.Popen(
                command, stdout=log, stderr=log, env={**os.environ, 'RUST_LOG': 'warn'}
            )
        self.connection = None

    def stop(self):
        if self.connection:
            self.connection.close()
        self.process.kill()
        self.process.wait()

    def fail(self, what):
        tail = self.log.read_text(errors='replace')[-2000:]
        raise SystemExit(f'{self.folder}: {what}\n{tail}')

    def connect(self):
        deadline = monotonic() + 120  # the guests are compiled first
        while monotonic() < deadline:
            if self.process.poll() is not None:
                self.fail(f'the server ended with {self.process.returncode}')
            try:
                self.connection = socket.create_connection(('127.0.0.1', self.port), 60)
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                return
            except ConnectionRefusedError:
                sleep(0.1)
        self.fail('no answer after two minutes')

    def send(self, method, path):
        """One request; returns the body of its answer, which must be a 200."""
        self.connection.sendall(
            f'{method} {path} HTTP/1.1\r\nHost: bench\r\nContent-Length: 0\r\n\r\n'.encode()
        )
        got = b''
        while (end := got.find(b'\r\n\r\n')) < 0:
            got += self.receive(path)
        head, body = got[:end].lower(), got[end + 4:]
        length = head.find(b'\r\ncontent-length:')
        if length >= 0:
            size = int(head[length + 17:].split(b'\r\n', 1)[0])
            while len(body) < size:
                body += self.receive(path)
        else:
            while not body.endswith(b'0\r\n\r\n'):
                body += self.receive(path)
        if not head.startswith(b'http/1.1 200'):
            self.fail(f'{method} {path}: {got[:300]!r}')
        return body

    def receive(self, path):
        part = self.connection.recv(65536)
        if not part:
            self.fail(f'{path}: the connection was closed')
        return part

    def cpu(self):
        """Seconds of CPU time that the server has used."""
        stat = Path(f'/proc/{self.process.pid}/stat').read_text().rsplit(')', 1)[1].split()
        return (int(stat[11]) + int(stat[12])) / TICK

    def memory(self):
        """Bytes of the server's own memory (resident, without files)."""
        resident, shared = Path(f'/proc/{self.process.pid}/statm').read_text().split()[1:3]
        return (int(resident) - int(shared)) * PAGE

    def new_actor(self):
        self.made += 1
        self.send('GET', f'/actor/counter/new-{self.made}')


def replay(side):
    body = side.send('POST', f'/actor/t/driver/call?to=wf/n-{STEPS}&path=/bench/replay')
    return b'200:parked' in body


def one_replay(side):
    if not replay(side):
        side.fail('a workflow that had recorded all its steps did not park')


CASES = {
    'hello, no actor': lambda s: s.send('GET', '/'),
    'read of an actor': lambda s: s.send('GET', '/actor/counter/one'),
    'write of an actor': lambda s: s.send('POST', '/actor/counter/one'),
    'call to an actor': lambda s: s.send('POST', '/actor/t/driver/call?to=counter/one&path=/'),
    'a new actor': Side.new_actor,
    f'replay of {STEPS} steps': one_replay,
}


def prepare(side):
    """Everything that a case needs, and some requests to warm up."""
    side.connect()
    side.send('POST', f'/actor/t/driver/call?to=wf/n-{STEPS}&path=/wasmkeep-workflow/v1/start')
    deadline = monotonic() + 120
    while not replay(side):
        if monotonic() > deadline:
            side.fail('the workflow did not record its steps within two minutes')
    for case in CASES.values():
        for _ in range(20):
            case(side)
    side.actor = actor_memory(side, 100)


def one_round(side, case, seconds):
    """CPU seconds, requests and the median time of an answer."""
    times = []
    before, end = side.cpu(), monotonic() + seconds
    while monotonic() < end:
        start = perf_counter()
        case(side)
        times.append(perf_counter() - start)
    return side.cpu() - before, len(times), median(times)


def measure(sides, case, rounds, seconds):
    """For each side: CPU per request and the time of an answer, in seconds."""
    seen = ([], [])
    for n in range(rounds):
        for i in (0, 1) if n % 2 == 0 else (1, 0):
            seen[i].append(one_round(sides[i], case, seconds))
    return [
        (sum(r[0] for r in side) / sum(r[1] for r in side), median(r[2] for r in side))
        for side in seen
    ]


def actor_memory(side, actors):
    """Bytes for one more actor, while the server has room to keep it: early,
    because the case of new actors fills it up."""
    before = side.memory()
    for _ in range(actors):
        side.new_actor()
    return (side.memory() - before) / actors


def percent(before, after):
    return (after / before - 1) * 100 if before > 0 else 0.0


def compare(sides, rounds, seconds, limit, out):
    """Measures every case; returns the names of those that became slower."""
    slower = []
    out(f"{'':24}{'CPU before':>12}{'after':>10}{'':>8}{'answer before':>16}{'after':>10}")
    for name, case in CASES.items():
        seen = []
        while len(seen) < 2:
            (cpu0, time0), (cpu1, time1) = measure(sides, case, rounds, seconds)
            more = percent(cpu0, cpu1)
            out(f'{name:24}{cpu0 * 1e6:9.1f} µs{cpu1 * 1e6:7.1f} µs{more:+7.1f} %'
                f'{time0 * 1e6:13.1f} µs{time1 * 1e6:7.1f} µs')
            seen.append(more)
            if more <= limit:
                break  # over the limit once may be chance, twice is not
        else:
            slower.append(name)
    return slower


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n', 1)[0])
    parser.add_argument('before', type=Path)
    parser.add_argument('after', type=Path)
    parser.add_argument('--limit', type=float, default=10, help='percent (10)')
    parser.add_argument('--rounds', type=int, default=10, help='of each case for each version (10)')
    parser.add_argument('--seconds', type=float, default=0.5, help='of one round (0.5)')
    args = parser.parse_args()
    for folder in (args.before, args.after):
        for file in ('wasmkeep', *(f'{g}.wasm' for g in GUESTS)):
            if not (folder / file).is_file():
                parser.error(f'{folder / file}: missing')
    with ExitStack() as stack:
        scratch = Path(tempfile.mkdtemp(prefix='wasmkeep-speed-'))
        stack.callback(shutil.rmtree, scratch, ignore_errors=True)
        sides = []
        for name, folder in (('before', args.before), ('after', args.after)):
            side = Side(folder.resolve(), scratch / name)
            stack.callback(side.stop)
            sides.append(side)
        print(f'before: {sides[0].version}\nafter:  {sides[1].version}', flush=True)
        for side in sides:
            prepare(side)
        slower = compare(sides, args.rounds, args.seconds, args.limit, lambda t: print(t, flush=True))
        memory = [side.actor for side in sides]
        print(f'memory of one more actor: {memory[0] / 1024:.0f} KiB before, '
              f'{memory[1] / 1024:.0f} KiB after ({percent(*memory):+.1f} %), not judged')
    if slower:
        print(f'SLOWER by more than {args.limit:g} %, twice: {", ".join(slower)}')
        return 1
    print(f'no case is more than {args.limit:g} % slower')
    return 0


if __name__ == '__main__':
    sys.exit(main())
