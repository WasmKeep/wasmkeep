#!/usr/bin/env python3
"""Replay gated.py RUN_DIR. Failure takes precedence over a void trial."""

import collections
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check
from gated import ACTORS, HOT, SINGLE, at_least

LIMIT = 120


class Judge:
    def __init__(self, run, data):
        self.run, self.data = run, data
        self.verdict = check.Verdict()
        self.phases = [f"kill{i}" for i in range(data["kills"])] + ["bucket1", "a", "b", "c", "bucket2"]
        self.bad = collections.defaultdict(list)
        self.told = collections.defaultdict(dict)
        self.counts = collections.Counter()
        self.longest = 0
        self.answers = 0
        self.errors = 0

    def conditions(self):
        d, v = self.data, self.verdict
        for key in ("initial", "final"):
            state = d[key]
            v.gate(key + " gated app", at_least(state["floor"]) and state["heads"]
                   and state["gated"] == ["ledger"] and set(state["versions"]) == set("abc"), str(state))
        rounds = d["rounds"]
        victims = ["abc"[i % 3] for i in range(d["kills"])]
        v.gate("kills and restarts", [r["node"] for r in rounds] == victims and
               all(r["exit"].endswith("exit -9") and d["begun"] < r["kill"] <= r["dead"] < r["ready"] <= d["ended"]
                   for r in rounds) and sorted(n for n, _, _ in d["starts"]) == sorted(list("abc") + victims),
               f"{len(rounds)} of {d['kills']}")
        hit = [r["held"] for r in rounds if r["before"] <= r["at"] <= r["kill"]
               and r["dead"] - r["before"] <= 1 and r["held"] > 0]
        v.valid("answers held on the victim", len(hit) >= max(2, (d["kills"] + 1) // 2),
                f"{len(hit)} of {d['kills']}, gauges {[r['held'] for r in rounds]}")
        v.valid("whole load", d["ended"] - d["begun"] >= d["seconds"], f"{d['seconds']} s wanted")
        v.gate("clean stops", len(d["stops"]) == 3 and all(s.endswith("exit 0") for s in d["stops"]), str(d["stops"]))
        v.gate("deep verification", d["verify"] == 0, f"exit {d['verify']}")
        for phase in self.phases:
            read = d["reads"][phase]
            if read.get("errors") or set(read["done"]) != set(ACTORS):
                self.bad["readable"].append((phase, read.get("errors")))
            if phase.startswith("kill"):
                i = int(phase[4:])
                if (read["at"] < rounds[i]["dead"] or read["via"] not in set("abc") - {rounds[i]["node"]}
                        or max(read["done"].values()) > self.deadline(i)):
                    self.bad["recovery read"].append(phase)
            elif (read["via"] != (phase if phase in "abc" else None) or read["at"] < d["ended"]):
                self.bad["read route"].append(phase)

    def deadline(self, i):
        rounds = self.data["rounds"]
        before = rounds[i + 1]["kill"] if i + 1 < len(rounds) else self.data["ended"]
        return min(rounds[i]["kill"] + LIMIT, before)

    def observe(self, channel, at, actor, pair):
        number, op = pair.split(":")
        if channel not in ("socket", "fetch", "call") or SINGLE.get(actor) != channel or not op.startswith(actor + "-"):
            self.bad["observer source"].append(pair)
        # The same receipt occurs in many snapshots. Retain the first
        # sighting of each pair, including conflicting numbers for one id.
        self.told[actor].setdefault((channel, int(number), op), at)

    def requests(self, actor):
        sent, ack, pending, phases, lanes = {}, {}, {}, set(), set()
        highest = active = peak = 0
        with (self.run / f"{actor}.log").open() as log:
            for line in log:
                kind, stamp, op, node, value = line.split()
                at = float(stamp)
                if kind == "sent":
                    if op in sent or not op.startswith(actor + "-"):
                        self.bad["request id"].append(op)
                    sent[op] = (at, highest)
                    pending[op] = (at, node, value)
                    if value == "load":
                        lanes.add(op.split("-")[1])
                        active += 1
                        peak = max(peak, active)
                    continue
                if kind != "done" or op not in pending:
                    self.bad["unexpected completion"].append(op)
                    continue
                start, via, phase = pending.pop(op)
                if phase == "load":
                    active -= 1
                self.longest = max(self.longest, at - start)
                if value == "timeout" or not 0 <= at - start <= LIMIT:
                    self.bad["request deadline"].append(op)
                if value == "invalid-number":
                    self.bad["HTTP number"].append(op)
                if not value.isdecimal():
                    self.errors += 1
                    continue
                number = int(value)
                ack[op] = (at, number)
                highest = max(highest, number)
                if phase == "load":
                    self.counts[actor] += 1
                if self.data["begun"] <= start <= self.data["ended"]:
                    self.answers += 1
                if phase.startswith("kill"):
                    i = int(phase[4:])
                    fault = self.data["rounds"][i]
                    if fault["dead"] <= start <= at <= self.deadline(i) and node in set("abc") - {fault["node"]}:
                        phases.add(phase)
                elif phase == "last" + via and via in "abc" and start >= self.data["ended"]:
                    phases.add(phase)
        if pending:
            self.bad["request deadline"].append(list(pending)[:3])
        for phase in [f"kill{i}" for i in range(self.data["kills"])] + ["lasta", "lastb", "lastc"]:
            if phase not in phases:
                self.bad["recovery write" if phase.startswith("kill") else "last write"].append((actor, phase))
        if actor != "receipts":
            wanted = 32 if actor in HOT else 1
            if len(lanes) != wanted or peak != wanted or not self.counts[actor]:
                self.bad["load"].append((actor, len(lanes), peak))
        return sent, ack

    def ledger(self, actor):
        sent, ack = self.requests(actor)
        previous = []
        for phase in self.phases:
            read = self.data["reads"][phase]
            lines = check.lines_of(self.run / phase, "ledger", actor)
            if lines is None:
                self.bad["readable"].append((phase, actor))
                continue
            ids, seen = [], set()
            for index, line in enumerate(lines, 1):
                seq, op = line.split()
                if op in seen:
                    self.bad["duplicate id"].append((phase, op))
                if int(seq) != index:
                    self.bad["sequence"].append((phase, actor, index, seq))
                ids.append(op)
                seen.add(op)
                if actor == "receipts" and ":" in op:
                    self.observe("call", read["at"], op.split(":")[1].split("-")[0], op)
                elif op not in sent or sent[op][0] > read["done"].get(actor, 0):
                    self.bad["unsent id"].append((phase, op))
                elif sent[op][1] >= index:
                    self.bad["write order"].append((phase, op))
            if ids[:len(previous)] != previous:
                self.bad["changed prefix"].append((phase, actor))
            previous = ids

            def require(channel, number, op):
                if not 1 <= number <= len(ids) or ids[number - 1] != op:
                    self.bad[channel + " missing or renumbered"].append((phase, actor, number, op))

            for op, (at, number) in ack.items():
                if at <= read["at"] or phase == "bucket2":
                    require("HTTP", number, op)
            for (channel, number, op), at in self.told[actor].items():
                if at <= read["at"] or phase == "bucket2":
                    require(channel, number, op)

    def judge(self):
        self.conditions()
        with (self.run / "heard.log").open() as log:
            for line in log:
                channel, at, actor, pair = line.split()
                if channel == "timeout":
                    self.bad["request deadline"].append((actor, pair))
                else:
                    self.observe(channel, float(at), actor, pair)
        self.ledger("receipts")
        for actor in HOT + list(SINGLE):
            self.ledger(actor)
        v, d = self.verdict, self.data
        for channel in ("socket", "call", "fetch"):
            heard = {a: len(self.told[a]) for a, way in SINGLE.items() if way == channel}
            v.valid(channel + " observed", all(heard.values()), f"{sum(heard.values())} pairs, {heard}")
        for name in ("load", "readable", "recovery read", "recovery write", "last write", "request deadline",
                     "duplicate id", "sequence", "write order", "unsent id", "changed prefix"):
            self.bad.setdefault(name, [])
        for channel in ("HTTP", "socket", "call", "fetch"):
            self.bad.setdefault(channel + " missing or renumbered", [])
        for name, problems in self.bad.items():
            detail = f"{len(problems)} {problems[:3]}" if problems else "ok"
            if problems and name.endswith("missing or renumbered"):
                wrong = {op for _, _, _, op in problems}
                stopped = {op for phase, _, _, op in problems if phase == "bucket2"}
                detail = f"{len(wrong)} distinct ids, {len(stopped)} in the stopped bucket, e.g. {problems[:3]}"
            v.gate(name, not problems, detail)
        uploads = sum(s["uploads"] for s in d["rounds"] + d["last"]) - sum(s["uploads"] for s in d["baseline"])
        seconds = d["ended"] - d["begun"]
        v.valid("upload samples", uploads > 0 and all(sorted(s["node"] for s in d[k]) == list("abc")
                                                      for k in ("baseline", "last")), str(uploads))
        print(f"load: {sum(self.counts.values())} acknowledged, {self.errors} errors overall, longest {self.longest:.3f} s")
        for actor in HOT + list(SINGLE):
            check.metric(f"gated_{actor}", round(self.counts[actor] / seconds, 2), "writes/s")
        print(f"{self.answers} write answers, {uploads} uploads, {self.answers / uploads:.3f} answers/upload"
              if uploads > 0 else "no uploads")
        return v


def report(run):
    try:
        verdict = Judge(run, json.loads((run / "trial.json").read_text())).judge()
    except (OSError, ValueError, TypeError, KeyError, IndexError, ZeroDivisionError) as error:
        print("FAIL incomplete or malformed evidence:", error)
        return 1
    if verdict.failed:
        print("FAIL", ", ".join(verdict.failed))
        return 1
    if verdict.void:
        print("VOID", ", ".join(verdict.void))
        return 3
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(report(pathlib.Path(sys.argv[1])))
