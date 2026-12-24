#!/usr/bin/env python3
"""One line a second about a node's CPU limit and its connections to the bucket,
beside getprobe (bench/results/2026-12-24-v0.18.3-restore-reads/gates.md).

    sample.py --binary BINARY --metrics IP:PORT --out FILE

Finds the running node whose executable is BINARY (as its own user: `ss` names
only the processes of the same user). Writes a JSON line a second: the CPU time,
throttled periods and throttled time of the node's control group; the machine's
CPU time and steal; the node's connections to port 443, how many are new since
the last line, their round trip and resends; and, from the metrics page, restore
reads, heartbeat listings and the requests on histories. Standard library only.
"""

import argparse
import http.client
import json
import os
import re
import subprocess
import sys
import time

WANTED = re.compile(
    r"^(wasmkeep_(?:restore_read|listing)_seconds_(?:sum|count)"
    r"|wasmkeep_bucket_requests_total\{operation=\"\w+\",status=\"ok\",family=\"(?:wal|snapshot|history)\"\}) (\S+)$", re.M)


def node(binary):
    """The node's process, or None while it is down."""
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if os.readlink(f"/proc/{pid}/exe") != binary:
                continue
            with open(f"/proc/{pid}/cmdline", "rb") as words:
                if b"\0serve\0" in words.read():
                    return int(pid)
        except OSError:
            continue
    return None


def control_group(pid):
    with open(f"/proc/{pid}/cgroup", encoding="ascii") as lines:
        path = lines.readline().strip().partition("::")[2]
    with open(f"/sys/fs/cgroup{path}/cpu.stat", encoding="ascii") as lines:
        stat = dict(line.split() for line in lines)
    return {k: int(stat[k]) for k in ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec") if k in stat}


def machine():
    with open("/proc/stat", encoding="ascii") as lines:
        ticks = [int(t) for t in lines.readline().split()[1:]]
    return {"ticks": sum(ticks[:8]), "idle": ticks[3], "steal": ticks[7]}


def connections(pid, known):
    text = subprocess.run(["ss", "-tinpH", "state", "established", "dport", "=", ":443"],
                          capture_output=True, text=True, timeout=5, check=False).stdout
    rtts, resent, now = [], 0, set()
    lines = text.splitlines()
    for first, second in zip(lines[::2], lines[1::2]):
        if f"pid={pid}," not in first:
            continue
        now.add(first.split()[2])
        if rtt := re.search(r"\brtt:([\d.]+)/", second):
            rtts.append(float(rtt[1]))
        if again := re.search(r"\bretrans:\d+/(\d+)", second):
            resent += int(again[1])
    rtts.sort()
    return now, {"open": len(now), "new": len(now - known), "resent": resent,
                 "rtt_ms": rtts[len(rtts) // 2] if rtts else None, "rtt_max_ms": rtts[-1] if rtts else None}


def page(address):
    con = http.client.HTTPConnection(address, timeout=2)
    try:
        con.request("GET", "/metrics", headers={"Host": "localhost"})
        return {k: float(v) for k, v in WANTED.findall(con.getresponse().read().decode())}
    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--binary", required=True)
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    binary, known, pid = os.path.realpath(args.binary), set(), None
    with open(args.out, "a", encoding="utf-8", buffering=1) as out:
        while True:
            begun = time.monotonic()
            line = {"at_ms": time.time_ns() // 1_000_000, "machine": machine()}
            if pid is None or not os.path.exists(f"/proc/{pid}"):
                pid, known = node(binary), set()
            line["pid"] = pid
            if pid:
                for name, read in (("cpu", lambda: control_group(pid)), ("metrics", lambda: page(args.metrics))):
                    try:
                        line[name] = read()
                    except (OSError, http.client.HTTPException) as error:
                        line[name] = type(error).__name__
                known, line["bucket"] = connections(pid, known)
            out.write(json.dumps(line) + "\n")
            time.sleep(max(0, 1 - (time.monotonic() - begun)))


if __name__ == "__main__":
    sys.exit(main())
