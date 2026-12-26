#!/usr/bin/env python3
"""Runs one `wasmkeep serve` for the kill test (bench/kill/README.md) and
kills it on request: the node is this process's own child, so nothing else on
the machine can be hit.

    node.py --listen IP:PORT --allow IP[,IP...] --log FILE --events FILE [--data DIR] [--later BINARY] -- BINARY serve ...

`POST /start`, `/kill` (SIGKILL) and `/stop` (SIGTERM, then wait) answer when
done; `GET /` says whether the node runs. With --data, `POST /wipe` takes the
stopped node's data directory away (renamed to DIR.gone-N): a disk lost. With --later,
every start but the first runs that file instead: an upgrade, one node at a time. Each request must come from an
address of --allow. Before a signal, the child's executable is checked against
BINARY. --events gets one JSON line per start, signal and exit; an exit nobody
asked for is `exit-unasked`, which fails the test. Standard library only.
"""

import argparse
import http.server
import json
import os
import signal
import subprocess
import sys
import threading
import time


class Node:
    def __init__(self, command, log, events, later=None):
        self.command, self.log, self.events = command, log, events
        self.binary, self.later = os.path.realpath(command[0]), later
        self.child = None
        self.asked = set()
        self.lock = threading.Lock()

    def event(self, what, **more):
        with open(self.events, "a", encoding="utf-8") as out:
            out.write(json.dumps({"at_ms": time.time_ns() // 1_000_000, "event": what, **more}) + "\n")

    def running(self):
        return self.child is not None and self.child.poll() is None

    def start(self):
        with self.lock:
            if self.running():
                return 409, "already running"
            if self.child is not None and self.later:
                self.command = [self.later, *self.command[1:]]
                self.binary = os.path.realpath(self.later)
            with open(self.log, "ab") as log:
                self.child = subprocess.Popen(self.command, stdout=log, stderr=log)
            self.event("start", pid=self.child.pid, binary=self.binary)
            threading.Thread(target=self.watch, args=(self.child,), daemon=True).start()
            return 200, f"started {self.child.pid}"

    def watch(self, child):
        code = child.wait()
        self.event("exit" if child.pid in self.asked else "exit-unasked", pid=child.pid, code=code)

    def wipe(self, data):
        with self.lock:
            if self.running():
                return 409, "running"
            if not data:
                return 409, "no --data"
            n = 1
            while os.path.exists(f"{data}.gone-{n}"):
                n += 1
            os.rename(data, f"{data}.gone-{n}")
            self.event("wipe")
            return 200, f"{data} is now {data}.gone-{n}"

    def signal(self, number, name):
        with self.lock:
            if not self.running():
                return 409, "not running"
            pid = self.child.pid
            exe = os.readlink(f"/proc/{pid}/exe")
            if exe != self.binary:
                return 500, f"refused: {pid} runs {exe}"
            self.asked.add(pid)
            self.event(name, pid=pid)
            self.child.send_signal(number)
            code = self.child.wait(60)
            return 200, f"{name} {pid}, exit {code}"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--listen", required=True)
    parser.add_argument("--allow", required=True)
    parser.add_argument("--log", required=True)
    parser.add_argument("--events", required=True)
    parser.add_argument("--data")
    parser.add_argument("--later")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    node = Node(command, args.log, args.events, args.later)
    allowed = set(args.allow.split(","))

    class Handler(http.server.BaseHTTPRequestHandler):
        def answer(self, status, text):
            body = (text + "\n").encode()
            self.send_response(status)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def refused(self):
            if self.client_address[0] in allowed:
                return False
            self.answer(403, "not from here")
            return True

        def do_GET(self):
            if not self.refused():
                self.answer(200, "running" if node.running() else "down")

        def do_POST(self):
            if self.refused():
                return
            if self.path == "/start":
                self.answer(*node.start())
            elif self.path == "/kill":
                self.answer(*node.signal(signal.SIGKILL, "kill"))
            elif self.path == "/stop":
                self.answer(*node.signal(signal.SIGTERM, "stop"))
            elif self.path == "/wipe":
                self.answer(*node.wipe(args.data))
            else:
                self.answer(404, "start, kill, stop or wipe")

        def log_message(self, *_):
            pass

    host, port = args.listen.rsplit(":", 1)
    server = http.server.ThreadingHTTPServer((host, int(port)), Handler)

    def leave(*_):
        # Once: a second signal would wait for the lock the first one holds.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        # The service is being stopped: the node goes with it, cleanly.
        node.signal(signal.SIGTERM, "stop")
        os._exit(0)

    signal.signal(signal.SIGTERM, leave)
    print(f"ready on {args.listen}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    sys.exit(main())
