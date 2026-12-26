#!/usr/bin/env python3
"""Stands in for the `wasmkeep` command in the tests of the SDKs' test kits, for what a real
node cannot be brought to: an answer that is refused or cut, and a kit that is gone or says
what no kit says. What comes of it: sdks/test-kit-story.txt. It speaks as `wasmkeep test-kit`
does (crates/wasmkeep-cli/src/test_kit_cmd.rs), and what it does is in the project's name."""

import json
import os
import socket
import sys
import threading
from collections import Counter

arguments = sys.argv[1 : sys.argv.index("--")]
if arguments[:2] != ["test-kit", "--project"]:
    sys.exit(f"not asked as the command is: {arguments}")
for given in arguments[3:]:
    if not given.startswith("--value=") or given.count("=") < 2:
        sys.exit(f"not --value=NAME=VALUE: {given}")
project = os.path.basename(arguments[2])

asked = Counter()


def answer(connection):
    with connection:
        raw = b""
        while b"\r\n\r\n" not in raw:
            some = connection.recv(65536)
            if not some:
                return
            raw += some
        head, body = raw.split(b"\r\n\r\n", 1)
        lines = head.decode().split("\r\n")
        path = lines[0].split(" ")[1]
        lengths = [line.split(":")[1] for line in lines if line.lower().startswith("content-length:")]
        while len(body) < int(lengths[0] if lengths else 0):
            body += connection.recv(65536)
        asked[path] += 1
        begin = b"HTTP/1.1 200 OK\r\nConnection: close\r\n"
        whole = asked[path] % 3 == 0
        if path == "/echo":
            connection.sendall(begin + b"Content-Length: %d\r\n\r\n" % len(body) + body)
        elif path == "/refused" and whole:
            connection.sendall(begin + b"Content-Length: 4\r\n\r\ntea\n")
        elif path == "/cut" and whole:
            connection.sendall(begin + b"Transfer-Encoding: chunked\r\n\r\n1\r\nt\r\n3\r\nea\n\r\n0\r\n\r\n")
        elif path == "/cut" and asked[path] % 3 == 1:
            connection.sendall(begin + b"Content-Length: 4\r\n\r\nte")
        elif path == "/cut":
            connection.sendall(begin + b"Transfer-Encoding: chunked\r\n\r\n1\r\nt\r\n")
        elif path == "/never":  # a byte each second, and no end
            connection.sendall(begin + b"Content-Length: 1000\r\n\r\n")
            while True:
                connection.sendall(b"x")
                threading.Event().wait(1)


def serve(listener):
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=answer, args=(connection,), daemon=True).start()


listener = socket.create_server(("127.0.0.1", 0))
threading.Thread(target=serve, args=(listener,), daemon=True).start()


def say(line):
    print(json.dumps(line, separators=(",", ":"), sort_keys=True), flush=True)


say({"ready": {"url": f"http://127.0.0.1:{listener.getsockname()[1]}", "form": 1}})
armed = None
cases = 0
for line in sys.stdin:
    if project == "gone":
        break
    said = json.loads(line)
    if said["do"] == "die":
        armed = {"at": said["at"], "actor": said["actor"]}
        say({"ok": {}})
    elif said["do"] == "status":
        # Two died; the words of it are elsewhere too.
        deaths = [{"actor": 'a/]"at":\\', "at": "now"}, {"actor": "", "at": "now"}]
        say({"ok": {"armed": armed, "deaths": deaths, "later": {"at": "now"}, "stalls": 0}})
    elif said["do"] == "case":
        cases += 1
        if cases == 1:
            say({"ok": {"case": {"number": 0}}})
        elif project == "no-count":
            say({"ok": {"case": None}})
        else:  # after a run that failed, too
            say({"ok": {"case": None, "deaths": 2}})
