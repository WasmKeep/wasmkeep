#!/usr/bin/env python3
"""Check channelsload files together (bench/channelsload/README.md).

    channels_check.py [--loss-phases hold,post] [--slow-phase slow]
                      [--p99-ms 1000] [--revokes N] [--revoke-within-ms 5000]
                      FILE.ndjson [FILE.ndjson ...]

Each FILE is one generator's output (`channelsload.mjs --out`). Three
results, each `ok` or `MISS` with the counts that missed:

  losses   every channel line of every file: 0 gaps (void numbers after the
           room client's recovery), 0 repeats, 0 messages of another room;
           every publish line of a loss phase: 0 unacknowledged; every
           complete line of a loss phase: no incomplete channel (a channel
           slowed in that phase aside); no file whose node did not select
           the protocol; every file ran to its end line.
  slow     in the slow phase, the chb windows' delivery p99 of each file at
           most --p99-ms (a file with no chb latency in that phase misses).
  revoke   at least --revokes revoke lines over the files (default: the sum
           the start lines asked for), each with the edge's one
           terminal frame (4403), the socket kept, the same socket's chb
           delivering within --revoke-within-ms of the close, and 0 gaps and
           0 repeats on that chb from the revoke on.

The loss phases default to every phase of a fixed length (a phase run
until a signal is where something outside happens, such as a restart).
A result without its phase in the files (no slow phase, no revoke) is
`skipped`. Generators whose own samples were saturated are listed. Exit
status 0 when nothing missed. Standard library only.
"""

import argparse
import json
import sys


class Bad(Exception):
    pass


def read(path):
    lines = {}
    with open(path, encoding="utf-8") as handle:
        for number, text in enumerate(handle, 1):
            if not text.strip():
                continue
            try:
                obj = json.loads(text)
            except json.JSONDecodeError as e:
                raise Bad(f"{path}:{number}: not JSON ({e})") from None
            if not isinstance(obj, dict) or "t" not in obj:
                raise Bad(f"{path}:{number}: a line without t")
            lines.setdefault(obj["t"], []).append(obj)
    if "start" not in lines:
        raise Bad(f"{path}: no start line")
    return lines


def check(files, loss_phases=None, slow_phase="slow", p99_ms=1000, revokes=None, within_ms=5000):
    """files: {name: lines by type}. Returns [(result, ok or None, detail)]."""
    out = []
    # Losses.
    miss = []
    for name, f in files.items():
        start = f["start"][0]
        phases = loss_phases if loss_phases is not None else [p["name"] for p in start["phases"] if p.get("secs") is not None]
        if "end" not in f:
            miss.append(f"{name}: no end line (the run did not finish)")
        for end in f.get("end", []):
            if end.get("protocol_not_selected"):
                miss.append(f"{name}: protocol not selected {end['protocol_not_selected']} times")
        for ch in f.get("channel", []):
            for key in ("gaps", "repeats", "misrouted"):
                if ch.get(key):
                    miss.append(f"{name}: {ch['user']} {ch['room']} {key} {ch[key]}")
        for p in f.get("publish", []):
            if p["phase"] in phases and p.get("unacknowledged"):
                miss.append(f"{name}: {p['room']} unacknowledged {p['unacknowledged']} in {p['phase']}")
        for c in f.get("complete", []):
            if c["phase"] not in phases:
                continue
            bad = [x for x in c.get("incomplete", []) if not x.get("slow")]
            if bad:
                miss.append(f"{name}: {len(bad)} channels incomplete after {c['phase']} ({bad[0]['user']} {bad[0]['room']} ...)")
            if c.get("unknown_heads"):
                miss.append(f"{name}: heads unknown after {c['phase']}: {' '.join(c['unknown_heads'])}")
    channels = sum(len(f.get("channel", [])) for f in files.values())
    out.append(("losses", not miss, miss or [f"{channels} channels, 0 gaps, 0 repeats, 0 unacknowledged, 0 incomplete"]))
    # Slow channel.
    if not any(p["name"] == slow_phase for f in files.values() for p in f["start"][0]["phases"]):
        out.append(("slow", None, [f"no phase {slow_phase}"]))
    else:
        miss, seen = [], []
        for name, f in files.items():
            windows = [w for w in f.get("window", []) if w["phase"] == slow_phase and w["group"] == "chb" and w["latency"]["count"]]
            if not windows:
                miss.append(f"{name}: no chb latency in {slow_phase}")
                continue
            worst = max(w["latency"]["p99_ms"] for w in windows)
            seen.append(f"{name}: chb p99 at most {worst} ms over {len(windows)} windows")
            if worst > p99_ms:
                miss.append(f"{name}: chb p99 {worst} ms > {p99_ms} ms")
        out.append(("slow", not miss, miss or seen))
    # Revoke.
    asked = sum(f["start"][0].get("revoke", 0) for f in files.values() if any(p["name"] == "revoke" for p in f["start"][0]["phases"]))
    want = asked if revokes is None else revokes
    got = [(name, r) for name, f in files.items() for r in f.get("revoke", [])]
    if not want and not got:
        out.append(("revoke", None, ["no revoke asked"]))
    else:
        miss = []
        if len(got) < want:
            miss.append(f"{len(got)} revokes, {want} wanted")
        for name, r in got:
            why = []
            if r.get("status") != 200 or not r.get("closed"):
                why.append(f"answered {r.get('status')} closing {r.get('closed')}")
            if not r.get("terminal") or r["terminal"].get("code") != 4403:
                why.append("no terminal frame 4403")
            elif r.get("terminal_frames") != 1:
                why.append(f"{r.get('terminal_frames')} terminal frames")
            if r.get("socket_closed"):
                why.append("the socket closed")
            if r.get("other_message_ms") is None or r["other_message_ms"] > within_ms:
                why.append(f"{r.get('other')} next message after {r.get('other_message_ms')} ms")
            after = r.get("other_after", {})
            if after.get("gaps") or after.get("repeats"):
                why.append(f"{r.get('other')} gaps {after.get('gaps')} repeats {after.get('repeats')}")
            if why:
                miss.append(f"{name}: {r['user']} {r['room']}: {'; '.join(why)}")
        out.append(("revoke", not miss, miss or [f"{len(got)} revokes: one terminal frame each, socket kept, chb delivering"]))
    saturated = [name for name, f in files.items() for e in f.get("end", []) if not e.get("generator", {}).get("valid", True)]
    if saturated:
        out.append(("generators", False, [f"{name}: saturated in 10% of its samples or more" for name in saturated]))
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="+")
    parser.add_argument("--loss-phases", help="comma-separated (default: every fixed-length phase)")
    parser.add_argument("--slow-phase", default="slow")
    parser.add_argument("--p99-ms", type=float, default=1000)
    parser.add_argument("--revokes", type=int)
    parser.add_argument("--revoke-within-ms", type=float, default=5000)
    args = parser.parse_args(argv)
    try:
        files = {path: read(path) for path in args.files}
    except (OSError, Bad) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    phases = None if args.loss_phases is None else [p for p in args.loss_phases.split(",") if p]
    status = 0
    for result, ok, detail in check(files, phases, args.slow_phase, args.p99_ms, args.revokes, args.revoke_within_ms):
        word = "skipped" if ok is None else "ok" if ok else "MISS"
        print(f"{result}: {word}")
        for d in detail:
            print(f"  {d}")
        if ok is False:
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
