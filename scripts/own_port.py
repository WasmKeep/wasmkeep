"""The address of a node that a script starts, from that node's own log.

A port that was free a moment ago can be another process's by the time a node
binds it, about 15 s later in a cluster: a script that only asks the port whether
a node is ready then talks to a stranger. So a node is given port 0 where it can
be, and one that must name its address before it starts (`--advertise`) gets a
picked one. Either way nothing is sent before the node's own `listening on` line,
and a node that found its port taken is started again on another.
"""
import re
import socket
import time

TRIES = 5


class Taken(Exception):
    """The node ended because another process has one of its ports."""


def picked():
    """An address free a moment ago, for a flag that cannot take port 0."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


def logged(text):
    """(public, metrics): the addresses a node logged, None for one it did not."""
    found = (re.search(mark + r"(127\.0\.0\.1:\d+)\b", text)
             for mark in ("listening on http://", "metrics on http://"))
    return tuple(match and match[1] for match in found)


def wait(child, log, seconds, metrics=True):
    """The (public, metrics) addresses that `child` logged in the file `log`, once
    it listens on them. Raises Taken if it ended for a port in use."""
    deadline = time.monotonic() + seconds
    while True:
        # Its end is read first: what it logged before is then all there.
        ended = child.poll()
        text = log.read_text(errors="replace")
        if ended is not None:
            if "Address already in use" in text:
                raise Taken(text[-2000:])
            raise RuntimeError(f"the node exited ({ended}) before it listened:\n{text[-6000:]}")
        public, measured = logged(text)
        if public and (measured or not metrics):
            return public, measured
        if time.monotonic() >= deadline:
            raise RuntimeError(f"the node did not listen within {seconds} s:\n{text[-6000:]}")
        time.sleep(0.1)


def start(spawn, log, seconds, metrics=True):
    """Calls `spawn()`, which starts a node that logs to the file `log` from its
    beginning, until one has its ports: (child, public, metrics)."""
    for tried in range(1, TRIES + 1):
        child = spawn()
        try:
            return child, *wait(child, log, seconds, metrics)
        except Taken:
            if tried == TRIES:
                raise
