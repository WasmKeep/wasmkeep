#!/usr/bin/env python3
"""Judges trouble.py RUN_DIR (PLAN.md, "The bucket stops under gated answers").

    trouble_check.py RUN_DIR [--bound BYTES]

Exit 0: PASS, 1: FAIL, 3: VOID. A failure takes precedence over a void trial. The most
bytes held and the most memory are figures. Only with --bound do held bytes decide: each
node must then have held no more than that in any sample. Standard library only.
"""

import argparse
import bisect
import collections
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check  # it finds ledger_check.py too
import ledger_check
from trouble import LARGE, SMALL, STRICT

LIMIT = 120  # s for a request to end, and for every actor to take a write after a round
SERVE = 60  # s for each node to acknowledge a gated write sent after the trouble
RESIDENT = 300  # actors in memory, all nodes together, before each trouble
# An upload that goes well takes less: an answer still held then is held by the trouble.
MET = 2
MUCH = 8 << 20  # bytes held then: large answers among them, or the figures say nothing of memory
GAP = 5  # s without a sample of a node that runs
PHASES = ("bucket1", "a", "b", "c", "bucket2")
MIB = 1 << 20


class Judge:
    def __init__(self, run, data, bound=None):
        self.run, self.data, self.bound = run, data, bound
        self.verdict = check.Verdict()
        self.rounds = data["rounds"]
        self.bad = {name: [] for name in (
            "acknowledged write missing", "answer before its write", "told row missing", "stale read", "ran though refused",
            "ledger", "readable", "outcome", "answer", "held answer ended otherwise", "last write")}
        self.ends = [collections.Counter() for _ in self.rounds]  # what became of the requests that met each round
        self.first = [{} for _ in self.rounds]  # node: when its first answer to a new gated write came
        self.any = [{} for _ in self.rounds]  # node: when its first answer of any kind came
        self.back = [{} for _ in self.rounds]  # actor: when the first write sent after the round was acknowledged
        self.rates = collections.Counter()
        self.told = self.longest = 0
        with (run / "samples.jsonl").open(encoding="utf-8") as lines:
            self.samples = [json.loads(line) for line in lines]

    def note(self, name, what):
        self.bad[name].append(what)

    def down(self, r, node):
        """When the killed node of this round was away, as the driver saw it."""
        if r["victim"] != node:
            return None
        return r["kill"], next(at for n, _, at in self.data["starts"] if n == node and at > r["kill"])

    # What was done.
    def conditions(self):
        d, v = self.data, self.verdict
        for key in ("initial", "final"):
            v.gate(f"{key} app", d[key]["gated"] == sorted([SMALL, LARGE]) and set(d[key]["versions"]) == set("abc"), str(d[key]))
        done = [[r["kind"], r["how"], r["victim"]] for r in self.rounds]
        v.valid("rounds", done == [list(p) for p in d["plan"]] and all(r["pass"] - r["held"] >= d["seconds"] for r in self.rounds),
                str([(r["kind"], round(r["pass"] - r["held"], 1)) for r in self.rounds]))
        odd, deaths = [], 0
        for r in self.rounds:
            for node in "abc":
                one, two = r["before"][node], r["after"][node]
                if r["victim"] == node:
                    deaths += 1
                    if not r["exit"].endswith("exit -9") or one["pid"] == two["pid"]:
                        odd.append((r["index"], node, r["exit"]))
                elif one["pid"] != two["pid"] or two["exit"] is not None:
                    odd.append((r["index"], node, "restarted or ended", two["exit"]))
        for one, two in zip(self.rounds, self.rounds[1:]):
            odd += [(two["index"], n, "restarted between") for n in "abc" if one["after"][n]["pid"] != two["before"][n]["pid"]]
        v.gate("no restart but of the killed node", not odd and len(d["starts"]) == 3 + deaths, str(odd) if odd else f"{deaths} killed")
        v.gate("clean stops", len(d["stops"]) == 3 and all(s.endswith("exit 0") for s in d["stops"]), str(d["stops"]))
        v.gate("deep verification", d["verify"] == 0, f"exit {d['verify']}")
        for phase in PHASES:
            errors = d["reads"][phase]["errors"]
            self.bad["readable"] += [(phase, a, e) for a, e in errors.items()]

    # What the nodes said of themselves.
    def looks(self):
        d, v = self.data, self.verdict
        most, resident = [], []
        met, seen, lapsed = [], [], []
        for r in self.rounds:
            here = f"round {r['index']} {r['kind']}"
            before = {n: [s for s in self.samples if s["node"] == n and s["at"] < r["hold"] and "resident" in s][-1:] for n in "abc"}
            resident.append(sum(s[0]["resident"] for s in before.values() if s and s[0]["at"] > r["hold"] - GAP))
            for node in "abc":
                away = self.down(r, node)
                until = away[0] if away else r["pass"]
                good = [s for s in self.samples if s["node"] == node and "answers" in s and r["held"] <= s["at"] <= until]
                times = [r["held"], *(s["at"] for s in good), until]
                gap = max(b - a for a, b in zip(times, times[1:]))
                if gap > GAP:
                    seen.append(f"{here} {node}: {gap:.1f} s")
                late = [s for s in good if s["at"] >= r["held"] + MET and s["at"] + s["took"] <= until and s["answers"] > 0]
                size = max((s["bytes"] for s in late), default=0)
                if size < MUCH or not r["stopped"][node]:
                    met.append(f"{here} {node}: {len(late)} samples with held answers, {size} bytes at most, "
                               f"{r['stopped'][node]} writes stopped")
                unknown = {}
                if good:
                    start, end = good[0]["unknown"], good[-1]["unknown"]
                    unknown = {k: n - start.get(k, 0) for k, n in end.items() if n > start.get(k, 0)}
                    if "lease_lost" in unknown:
                        lapsed.append(f"{here} {node}: {unknown['lease_lost']}")
                # The most of it may come as the actors start again.
                good = [s for s in self.samples if s["node"] == node and "answers" in s and "rss" in s
                        and r["held"] <= s["at"] <= (until if away else r["recovered"])]
                most.append((here, node, max((s["bytes"] for s in good), default=0), max((s["answers"] for s in good), default=0),
                             max((s.get("rss", 0) for s in good), default=0), r["stopped"][node], unknown))
        v.valid("actors in memory", bool(resident) and min(resident) >= RESIDENT,
                f"{resident} before the rounds, at least {RESIDENT} wanted")
        v.valid("trouble met held answers", bool(most) and not met, "; ".join(met) or "on every node in every round")
        # Only the writes of actors stop. A node whose own lease ran out lets go of its answers for that.
        v.valid("leases held", not lapsed, "; ".join(lapsed) or "no answer given up for one")
        v.valid("samples", not seen, "; ".join(seen) or f"{len(self.samples)}, no gap above {GAP} s in a trouble")
        for here, node, size, answers, rss, stopped, unknown in most:
            print(f"{here} {node}: at most {size / MIB:.1f} MiB in {answers} answers held, {rss / MIB:.0f} MiB resident; "
                  f"{stopped} writes stopped; unknown {unknown or 0}")
        peaks = {}
        for node in "abc":
            mine = [s for s in self.samples if s["node"] == node]
            held = [s["bytes"] for s in mine if "bytes" in s]
            quiet = [s["rss"] for s in mine if "rss" in s and d["warm"] <= s["at"] < self.rounds[0]["hold"]]
            peaks[node] = max(held)
            check.metric(f"trouble_held_bytes_peak_{node}", peaks[node], "bytes")
            check.metric(f"trouble_held_answers_peak_{node}", max(s["answers"] for s in mine if "answers" in s))
            check.metric(f"trouble_resident_bytes_before_{node}", max(quiet, default=0), "bytes")
            check.metric(f"trouble_resident_bytes_sampled_{node}", max(s["rss"] for s in mine if "rss" in s), "bytes")
            check.metric(f"trouble_resident_bytes_peak_{node}", max(s["peak"] for s in mine if "peak" in s), "bytes")
            if room := [s["room"] for s in mine if "room" in s]:
                check.metric(f"trouble_room_bytes_{node}", f"{min(room)}..{max(room)}", "bytes")
        if self.bound is not None:
            v.gate("bound", max(peaks.values()) <= self.bound, f"{peaks} bytes, {self.bound} allowed")

    def between(self, sent, done):
        """The round whose trouble lasted from before `sent` until after `done`, if any."""
        return next((r for r in self.rounds if r["held"] < sent and done < r["pass"]), None)

    # What the callers were told.
    def requests(self, cls, name):
        """(sent {id: at}, acknowledged {id: (at, number)}, ids that did not run, readings)."""
        actor, sent, acked, refused, told, open_ = f"{cls}/{name}", {}, {}, set(), [], {}
        last = {f"last{n}" for n in "abc"}  # one more write through each node, at the end
        kills = [(r["victim"], *self.down(r, r["victim"])) for r in self.rounds if r["victim"]]
        with (self.run / f"{cls}-{name}.log").open(encoding="utf-8") as log:
            for line in log:
                kind, *words = line.split()
                if kind == "told":
                    begun, at, node, rows = words
                    told.append((float(begun), float(at), node, [(int(s), op) for s, op in (r.split(":") for r in rows.split(","))]))
                    continue
                at, op, node, *what = words
                at = float(at)
                if kind == "sent":
                    if op in sent:
                        self.note("outcome", (actor, op, "sent twice"))
                    sent[op] = at
                    open_[op] = at, node
                    continue
                if kind != "done" or op not in open_:
                    self.note("outcome", (actor, op, "ended and was not under way"))
                    continue
                begun, asked = open_.pop(op)
                what = what[0]
                self.longest = max(self.longest, at - begun)
                if what == "timeout" or at - begun > LIMIT:
                    self.note("outcome", (actor, op, what, round(at - begun, 1)))
                elif what == "invalid-answer":
                    self.note("answer", (actor, op))
                elif not (what in ("ok", "unknown", "not-run") or what.isdecimal() or what.startswith("http-")):
                    # No answer at all: only the node that was killed may leave a caller so.
                    if not any(asked == victim and begun <= back and at >= kill for victim, kill, back in kills):
                        self.note("outcome", (actor, op, what, f"node {asked} was not killed"))
                good = what == "ok" or what.isdecimal()
                for r in self.rounds:
                    if begun < r["pass"] and at > r["held"]:
                        if cls != STRICT and what.startswith("http-"):
                            self.note("held answer ended otherwise", (actor, op, what, f"round {r['index']}"))
                        word = "answered" if good else what if what in ("unknown", "not-run") or what.startswith("http-") else "broken"
                        self.ends[r["index"]][word] += 1
                if what == "not-run":
                    refused.add(op)
                if not good:
                    continue
                acked[op] = at, int(what) if what.isdecimal() else None
                last.discard(op.split("-")[1])
                if r := self.between(begun, at):
                    self.note("answer before its write", (actor, op, f"round {r['index']}",
                                                         f"{r['pass'] - at:.1f} s before the bucket took it"))
                self.counted(cls, actor, begun, at, node)
        for op, (at, node) in open_.items():
            self.note("outcome", (actor, op, f"never ended, node {node}"))
        self.bad["last write"] += [(actor, lane) for lane in sorted(last)]
        return sent, acked, refused, told

    def counted(self, cls, actor, begun, at, node):
        d = self.data
        if d["warm"] <= at <= d["ended"]:
            when = "trouble" if any(r["held"] <= at <= r["pass"] for r in self.rounds) else \
                "after" if any(r["pass"] < at <= r["recovered"] for r in self.rounds) else "quiet"
            self.rates[cls, when] += 1
        for i, r in enumerate(self.rounds):
            # Of this round alone: what the next one brings is not its recovery.
            if r["passed"] <= at and (i + 1 == len(self.rounds) or at < self.rounds[i + 1]["hold"]):
                if cls != STRICT:
                    self.any[i][node] = min(at, self.any[i].get(node, at))
                if begun >= r["passed"]:
                    self.back[i][actor] = min(at, self.back[i].get(actor, at))
                    if cls != STRICT:
                        self.first[i][node] = min(at, self.first[i].get(node, at))

    # What the actors hold.
    def ledger(self, cls, name):
        actor = f"{cls}/{name}"
        sent, acked, refused, told = self.requests(cls, name)
        owner, highest, whole = dict.fromkeys(sent, actor), 0, []
        answers = sorted((at, number) for at, number in acked.values())
        tops = []
        for _, number in answers:
            highest = max(highest, number)
            tops.append(highest)
        for begun, at, _, rows in told:
            self.told += 1
            known = bisect.bisect_right(answers, (begun, 0))
            if known and rows[-1][0] < tops[known - 1]:
                self.note("stale read", (actor, rows[-1][0], tops[known - 1]))
            for seq, op in rows:
                if (r := self.between(sent.get(op, 0), at)) is not None:
                    self.note("answer before its write", (actor, op, f"round {r['index']}", "told to a reader"))
        for phase in PHASES:
            read, lines = self.data["reads"][phase], check.lines_of(self.run / phase, cls, name)
            if lines is None:
                self.note("readable", (phase, actor, "no lines"))
                continue
            rows = [(int(seq), op) for seq, op in map(str.split, lines)]
            known = {op: (actor, {number}) for op, (at, number) in acked.items() if at <= read["at"]}
            summary, problems = ledger_check.check(owner, known, {actor: rows})
            lost = [p for p in problems if "is missing" in p or "acknowledged as seq" in p]
            self.bad["acknowledged write missing"] += [(phase, p) for p in lost]
            self.bad["ledger"] += [(phase, p) for p in problems if p not in lost]
            if rows[:len(whole)] != whole:
                self.note("ledger", (phase, f"{actor}: not what the reading before it begins with"))
            whole = rows
            there = {op for _, op in rows}
            self.bad["ran though refused"] += [(phase, actor, op) for op in refused & there]
            for _, at, _, seen in told:
                if at <= read["at"]:
                    self.bad["told row missing"] += [(phase, actor, *row) for row in seen
                                                     if not 0 < row[0] <= len(rows) or rows[row[0] - 1] != row]

    def count(self, cls, name):
        """An actor of large answers counts them: at least those acknowledged, at most those sent."""
        actor, before = f"{cls}/{name}", 0
        sent, acked, refused, _ = self.requests(cls, name)
        for phase in PHASES:
            read, lines = self.data["reads"][phase], check.lines_of(self.run / phase, cls, name)
            if lines is None:
                self.note("readable", (phase, actor, "no lines"))
                continue
            held, known = int(lines[0]), sum(at <= read["at"] for at, _ in acked.values())
            possible = sum(at <= read["done"] for op, at in sent.items() if op not in refused)
            if held < known:
                self.note("acknowledged write missing", (phase, f"{actor}: {held} counted, {known} acknowledged"))
            if held > possible:
                self.note("ledger", (phase, f"{actor}: {held} counted, {possible} sent and not refused"))
            if held < before:
                self.note("ledger", (phase, f"{actor}: {held} counted after {before}"))
            before = held

    def recovery(self):
        wanted = [a for a in self.data["actors"] if not a.startswith(f"{SMALL}/new")]
        slow, asleep = [], []
        for i, r in enumerate(self.rounds):
            took = {n: round(self.first[i][n] - r["passed"], 2) for n in "abc" if n in self.first[i]}
            at_all = {n: round(self.any[i][n] - r["passed"], 2) for n in "abc" if n in self.any[i]}
            actors = {a: self.back[i][a] - r["passed"] for a in wanted if a in self.back[i]}
            slow += [f"round {i} {n}: {took.get(n, 'never')}" for n in "abc" if took.get(n, SERVE + 1) > SERVE]
            asleep += [f"round {i} {a}" for a in wanted if actors.get(a, LIMIT + 1) > LIMIT]
            print(f"round {i} {r['kind']}: first answer after {at_all} s, first to a new write after {took} s, every actor after "
                  f"{max(actors.values(), default=0):.1f} s; requests that met it: {dict(self.ends[i].most_common())}")
            check.metric(f"trouble_serve_again_{i}", max(took.values(), default=-1), "s")
        self.verdict.gate("every node serves again", not slow, "; ".join(slow) or f"within {SERVE} s")
        self.verdict.gate("every actor takes a write again", not asleep, f"{len(asleep)} not within {LIMIT} s: {asleep[:3]}" if asleep
                          else f"within {LIMIT} s")

    def judge(self):
        self.conditions()
        self.looks()
        for actor in self.data["actors"]:
            cls, name = actor.split("/")
            (self.count if cls == LARGE else self.ledger)(cls, name)
        self.recovery()
        for name, problems in self.bad.items():
            self.verdict.gate(name, not problems, f"{len(problems)}, e.g. {problems[:3]}" if problems else "ok")
        self.verdict.valid("load", all(self.rates[c, "quiet"] for c in (SMALL, LARGE, STRICT)) and self.told > 0,
                           f"{sum(self.rates.values())} acknowledged writes, {self.told} readings")
        d = self.data
        for text, n in sorted(d["said"].items()):
            print(f"{n} times {text}")
        trouble = sum(r["pass"] - r["held"] for r in self.rounds)
        after = sum(r["recovered"] - r["pass"] for r in self.rounds)
        for when, seconds in (("quiet", d["ended"] - d["warm"] - trouble - after), ("trouble", trouble), ("after", after)):
            for cls in (SMALL, LARGE, STRICT):
                check.metric(f"trouble_{cls}_{when}", round(self.rates[cls, when] / seconds, 1), "writes/s")
        check.metric("trouble_longest_request", round(self.longest, 1), "s")
        return self.verdict


def report(run, bound=None):
    try:
        verdict = Judge(run, json.loads((run / "trial.json").read_text(encoding="utf-8")), bound).judge()
    except (OSError, ValueError, TypeError, KeyError, IndexError, StopIteration, ZeroDivisionError, ledger_check.Bad) as error:
        print(f"FAIL incomplete or malformed evidence: {type(error).__name__}: {error}")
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
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--bound", type=int, help="bytes of held answers that each node may have")
    given = parser.parse_args()
    sys.exit(report(given.run, given.bound))
