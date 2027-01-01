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
asked for is `exit-unasked` (expected only for a proven fence in the live-owner
cells). POST routes pause and resume wait for the state change. GET info
reports PID, exit and lease diagnostics, GET memory the child's resident bytes now
(`rss`, `anon` without mapped files) and the most since its start (`peak`). --clock LIB enables POST clock/MS
for the child only. Standard library only.
"""

import argparse
import http.server
import json
import os
import pathlib
import signal
import subprocess
import sys
import threading
import time


class Node:
    def __init__(self, command, log, events, later=None, clock=None):
        self.command, self.log, self.events = command, log, events
        self.binary, self.later = os.path.realpath(command[0]), later
        self.clock = os.path.realpath(clock) if clock else None
        self.offset = pathlib.Path(events + ".ms").resolve()
        self.log_start = 0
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
            env = os.environ.copy()
            if self.clock:
                self.set_offset(0)
                env.update(LD_PRELOAD=self.clock, KILL_CLOCK_FILE=str(self.offset))
            with open(self.log, "ab") as log:
                self.log_start = log.tell()
                self.child = subprocess.Popen(self.command, stdout=log, stderr=log, env=env)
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

    def set_offset(self, ms):
        temp = self.offset.with_suffix(".new")
        temp.write_text(str(ms), encoding="ascii")
        temp.replace(self.offset)

    def change_clock(self, ms):
        with self.lock:
            if not self.clock or abs(ms) > 3600000 or not self.running():
                return 409, "need a running --clock node and at most an hour"
            pid = self.child.pid
            maps = pathlib.Path(f"/proc/{pid}/maps").read_text().splitlines()
            if not any(line.endswith(" " + self.clock) for line in maps):
                return 500, "clock library not mapped by child"
            self.set_offset(ms)
            self.event("clock", pid=pid, ms=ms)
            return 200, str(pid)

    def info(self):
        with self.lock:
            if self.child is None:
                return {}
            with open(self.log, "rb") as log:
                log.seek(self.log_start)
                lines = [line.decode(errors="replace").strip() for line in log
                         if b"a peer fenced it" in line or b"this node's clock" in line]
            return dict(pid=self.child.pid, exit=self.child.poll(), diagnostics=lines[-20:])

    def memory(self):
        """Without the lock: a kill under way must not hold a look up."""
        child = self.child
        if child is None:
            return {}
        try:
            text = pathlib.Path(f"/proc/{child.pid}/status").read_text()
        except OSError:
            return {}
        # A process that ended has no memory lines.
        kb = {line.split(":")[0]: line.split()[1] for line in text.splitlines() if line.startswith(("VmRSS", "VmHWM", "RssAnon"))}
        if len(kb) < 3:
            return {}
        return dict(pid=child.pid, rss=int(kb["VmRSS"]) * 1024, anon=int(kb["RssAnon"]) * 1024, peak=int(kb["VmHWM"]) * 1024)

    def signal(self, number, name):
        with self.lock:
            if not self.running():
                return 409, "not running"
            pid = self.child.pid
            exe = os.readlink(f"/proc/{pid}/exe")
            if exe != self.binary:
                return 500, f"refused: {pid} runs {exe}"
            if number in (signal.SIGSTOP, signal.SIGCONT):
                self.child.send_signal(number)
                deadline = time.monotonic() + 2
                while self.running():
                    state = pathlib.Path(f"/proc/{pid}/status").read_text().split("State:")[1].split()[0]
                    if (state == "T") == (number == signal.SIGSTOP):
                        break
                    if time.monotonic() > deadline:
                        return 500, f"{pid} still in state {state}"
                    time.sleep(0.005)
                if number == signal.SIGSTOP and not self.running():
                    return 500, "exited before stop"
                self.event(name, pid=pid)
                return 200, str(pid)
            self.asked.add(pid)
            self.event(name, pid=pid)
            self.child.send_signal(number)
            if number == signal.SIGTERM:
                self.child.send_signal(signal.SIGCONT)  # cleanup even during a pause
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
    parser.add_argument("--clock")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    node = Node(command, args.log, args.events, args.later, args.clock)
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
            if self.refused():
                return
            if self.path.removeprefix("/") == "info":
                self.answer(200, json.dumps(node.info()))
            elif self.path.removeprefix("/") == "memory":
                self.answer(200, json.dumps(node.memory()))
            else:
                self.answer(200, "running" if node.running() else "down")

        def do_POST(self):
            if self.refused():
                return
            route = self.path.removeprefix("/")
            if route == "start":
                self.answer(*node.start())
            elif route == "pause":
                self.answer(*node.signal(signal.SIGSTOP, "pause"))
            elif route == "resume":
                self.answer(*node.signal(signal.SIGCONT, "resume"))
            elif route.startswith("clock/"):
                try:
                    ms = int(route.removeprefix("clock/"))
                except ValueError:
                    return self.answer(400, "expected milliseconds")
                self.answer(*node.change_clock(ms))
            elif route == "kill":
                self.answer(*node.signal(signal.SIGKILL, "kill"))
            elif route == "stop":
                self.answer(*node.signal(signal.SIGTERM, "stop"))
            elif route == "wipe":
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
