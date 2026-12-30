#!/usr/bin/env python3
"""Judges one cell of tenures.py from its directory (bench/kill/PLAN.md).

    tenures_check.py RUN_DIR --six
    tenures_check.py RUN_DIR [--retention SECS] --deaths N [--quick-starts N] [--soon N]

RUN_DIR holds what tenures.sh leaves, and each node's events-[abc].jsonl and
node-[abc].log. --retention judges whether the tenures were old: at each kill, and
at the clean stop, at least 10 actors of each write mode held for longer than that,
with a snapshot taken in the tenure and nothing left of its first minute.
--quick-starts asks for at least N clean stops that were complete, --soon for N of
those within 40 s of the node's start: such a stop that was not complete fails the cell,
unless the node's log says that the bucket lost an answer just before. Prints a line per gate, validity condition and number, as
check.py does. Exit 0: every gate passed and the cell is valid; 1: a gate failed;
3: no gate failed, but the cell is void. Standard library only.
"""

import argparse
import collections
import datetime
import json
import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check  # noqa: E402
from tenures import SIX  # noqa: E402
from check import ledger_check, metric, percentile  # noqa: E402

MODE = check.MODE
ACTORS = {"ledger": 24, "hledger": 24, "ledgerb": 24, "hledgerb": 24, "ledgerh": 48}
AGAIN = 120  # seconds until an actor must acknowledge a write again
BEFORE = "before this node started"  # why a node refuses a call signed before its start
WAITED = 10  # seconds: a start that waited out a lease took longer than this
LEASE = 15_000  # ms: a lease's ttl plus grace
SKEW = 1_000  # ms: how far two clocks may be apart
SOON = 40  # seconds: for that long a request without an answer keeps a stop from being complete
LOST = re.compile("answer lost|landed unanswered|landed without its answer|timed out; retrying|upload stalled|did not land|given up|no answer|went unanswered")


def rows(path):
    """The objects of a file with one JSON object a line."""
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def waits(log):
    """For each write, (seconds until its first acknowledgement, or None; actor; when
    it was sent; the last attempt). The pauses of the clients are not in it."""
    sent, out, tried = {}, [], {}
    for _, words in ledger_check.events(log, {}):
        at, op = float(words[1]), (words[2], words[3])
        if words[0] == "sent":
            sent[op] = at
        elif words[0] == "ack" and op in sent:
            out.append((at - sent[op], op[0], sent.pop(op), at))
        tried[op] = at
    return out + [(None, op[0], at, tried[op]) for op, at in sent.items()]


def flushes(log, class_, folders):
    """The actors that answer after `storage.flush`: problems, and how many answers,
    how many events cut."""
    told, tries, cut, problems = collections.defaultdict(list), collections.Counter(), 0, []
    with open(log, encoding="utf-8") as lines:
        for words in map(str.split, lines):
            if words[0] == "sent":
                tries[words[2]] += not words[3].startswith("look-")
            elif words[0] == "ack":
                told[words[2]].append((int(words[4]), words[3].startswith("look-")))
            elif "not_durable" in words[4]:
                cut += 1
    for actor, values in told.items():
        # One that wrote says more than the one before; one that did not, no less.
        if any(b < a or b == a and not look for (a, _), (b, look) in zip(values, values[1:])):
            problems.append(f"{actor}: a later flush did not say more than an earlier one")
        top = values[-1][0]
        for name, folder in folders.items():
            lines = check.lines_of(folder, class_, actor)
            if lines is None:
                problems.append(f"{actor}: not readable, {name}")
                continue
            held = int(dict(line.split() for line in lines)["plain"])
            if not top <= held <= tries[actor]:
                problems.append(f"{actor}: holds {held}, {top} flushed, {tries[actor]} sent, {name}")
    return problems, sum(map(len, told.values())), cut


def moment(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def old_tenures(run, retention):
    """For each kill or clean stop, how many actors of each mode were held by that node
    since before the retention, with a snapshot of that tenure and nothing left of its
    first minute. An actor whose owner changed for no reason we know does not count."""
    actions = rows(run / "actions.jsonl")
    gone = [(a["at_ms"] / 1000, a["node"]) for a in actions if a["what"] in ("kill", "stop")]
    since, before, out = {}, {}, []
    first = {}
    for class_ in ACTORS:
        with open(run / "logs" / f"{class_}.log", encoding="utf-8") as lines:
            for words in map(str.split, lines):
                if words[0] == "ack":
                    first.setdefault(f"{class_}/{words[2]}", float(words[1]))
    looks = rows(run / "actors.jsonl")
    for look in looks:
        at = look["at_ms"] / 1000
        for actor, owner in look["owners"].items():
            if actor not in before:
                since[actor] = first.get(actor)
            else:
                left = [t for t, node in gone if before[actor][1] < t < at and node == before[actor][0]]
                if left:
                    # Nobody held it at once: the first answer after that is its new tenure's.
                    since[actor] = left[-1]
                elif owner != before[actor][0]:
                    since[actor] = None
            before[actor] = (owner, at)
        good = collections.Counter({MODE[class_]: 0 for class_ in ACTORS})
        for actor, history in look["histories"].items():
            begun = since.get(actor)
            if begun is None or at - begun <= retention:
                continue
            snapshots = [moment(t) for _, t in history["snapshot"]]
            everything = snapshots + [moment(t) for _, t in history["wal"][1:]]
            if snapshots and max(snapshots) > begun and min(everything) > begun + 60:
                good[MODE[actor.partition("/")[0]]] += 1
        out.append((look["nodes"], dict(good)))
    return out


def judge_starts_by_the_clock(verdict, run, actions, quick):
    """Line 6 as it was for the cells that began before the leases were read: from the
    start command, which is not the moment a wait counts from. Kept for those runs."""
    # Each start: after what, and whether the node had to wait out its earlier lease.
    unfinished = [(node, moment(line.split()[0])) for node, line in check.logged(run, "the stop was not complete")]
    after, starts = {}, []
    for a in actions:
        at = a["at_ms"] / 1000
        if a["what"] in ("stop", "kill"):
            after[a["node"]] = (a["what"], at)
        elif a["what"] == "start" and a["node"] in after:
            how, down = after[a["node"]]
            if how == "stop" and any(n == a["node"] and down - 2 < t < at + 2 for n, t in unfinished):
                how = "stop that was not complete"
            elif at - down > 5 and how == "kill":
                how = "kill, a while later"
            after[a["node"]] = (how, at)
        elif a["what"] == "ready" and a["node"] in after:
            starts.append((a["node"], after[a["node"]][0], max(a["seconds"].values())))
    for how in sorted({h for _, h, _ in starts}):
        print(f"starts after a {how}: ready after {', '.join(f'{s:.1f}' for _, h, s in starts if h == how)} s")
    clean = [s for _, h, s in starts if h == "stop"]
    slow = [s for s in clean if s > WAITED]
    verdict.gate("a start after a complete stop waits for nothing", not slow, f"over {WAITED} s: {slow}" if slow else f"{len(clean)} starts, all ready within {WAITED} s")
    owed = [(n, h, s) for n, h, s in starts if h in ("kill", "stop that was not complete")]
    early = [x for x in owed if x[2] <= WAITED]
    verdict.gate("a start at once after a kill, or a stop that was not complete, waits", not early, str(early) if early else f"{len(owed)} starts, none ready within {WAITED} s")
    if quick:
        verdict.valid("starts right after a complete stop", len(clean) >= quick, f"{len(clean)}, {quick} wanted")
    if clean:
        metric("tenures/start_after_stop_max", round(max(clean) * 1e9), "ns")


def successions(run):
    """For each process that followed another under a node id, by the lease in the
    bucket alone: when the earlier one last wrote it as live, whether its stop said
    that it was complete, when the next one first wrote it, and for how long at most
    nobody looked in between. Both times are of the machine's own clock."""
    out, last = [], {}
    for seen in rows(run / "leases.jsonl"):
        old = last.get(seen["node"])
        if old and old["instance"] != seen["instance"]:
            out.append({"node": seen["node"], "old_ms": old["written"], "complete": old["complete"], "ended": old["state"],
                        "new_ms": seen["written_at_ms"], "blind_ms": seen["at_ms"] - (seen["before_ms"] or 0)})
            old = None
        # A write of the earlier process that lands late counts: the newest date does.
        last[seen["node"]] = {"instance": seen["instance"], "state": seen["state"], "complete": seen["complete"],
                              "written": max(seen["written_at_ms"], old["written"] if old else 0)}
    return out


def judge_starts(verdict, run, actions, quick, soon=0):
    """Line 6 of the gates: a start waits when it must, by the lease in the bucket;
    and only then, by the wait that the node logs."""
    checks, ready = collections.defaultdict(list), collections.defaultdict(list)
    for _, line in check.logged(run, "checking that no other process runs node id"):
        words = line.split()
        checks[words[words.index("id") + 1].rstrip(";")].append((moment(words[0]) * 1000, int(line.rpartition("wait_ms=")[2])))
    for _, line in check.logged(run, "ready to take actors"):
        words = line.split()
        ready[words[words.index("id") + 1].rstrip(":")].append(moment(words[0]) * 1000)
    early, waited, blind, owed, free, waits = [], [], [], 0, 0, []
    every = list(successions(run))
    for s in every:
        node, old, new = s["node"], s["old_ms"], s["new_ms"]
        # The earlier process said so of itself too, right after its first write: only what
        # comes after the next one's own check is the next one's.
        began = min((at for at, _ in checks[node] if at > old), default=new)
        took = min([new, *(t for t in ready[node] if began <= t <= new + 5000)])
        if s["complete"]:
            free += 1
            # A process that was stopped at once: the check after that is the next one's.
            until = min([new + 1000, *(t["old_ms"] for t in every if t["node"] == node and t["old_ms"] > old)])
            for at, wait in checks[node]:
                # Up to 2 s after the earlier one's last write the clocks may differ.
                if old < at <= until and wait > max(0, old + 2 * SKEW - at) + 50:
                    waited.append((node, wait))
        else:
            owed += 1
            waits.append(round((took - old) / 1000, 1))
            if took - old < LEASE:
                early.append((node, took - old))
        if s["blind_ms"] > 2500:
            blind.append((node, s["blind_ms"]))
    verdict.gate("no lease taken before the one before it ran out", not early,
                 f"node and ms: {early}" if early else f"{owed} starts after a kill or an incomplete stop, the soonest {min(waits, default=0)} s after its last write (15 s wanted)")
    verdict.gate("a start after a complete stop waits for nothing", not waited, f"node and ms: {waited}" if waited else f"{free} starts, none waited")
    verdict.valid("the leases were read all the time", not blind and owed + free > 0, f"nobody looked for (ms): {blind}" if blind else f"{owed + free} successions seen")

    # Of the machine's stops, both apps' leases must say so.
    stops = whole = 0
    seen = rows(run / "leases.jsonl")
    started, asked, young = {}, {}, []
    for a in actions:
        if a["what"] in ("start", "stop"):
            (started if a["what"] == "start" else asked)[a["node"]] = a["at_ms"] / 1000
        if a["what"] == "stop done":
            stops += 1
            last = {}
            for s in seen:
                if s["node"] in (a["node"], f"held-{a['node']}") and s["at_ms"] <= a["at_ms"] + 1500 and s["state"] == "released":
                    last[s["node"]] = s
            good = len(last) == 2 and all(s["complete"] for s in last.values())
            whole += good
            at = asked[a["node"]] if a["node"] in asked else a["at_ms"] / 1000
            if at - started.get(a["node"], -SOON) < SOON:
                young.append((a["node"], at, good))
    if quick:
        verdict.valid("complete stops", whole >= quick, f"{whole} of {stops}, {quick} wanted")
    if soon:
        lost = [(n, moment(line.split()[0])) for n, line in check.logged(run, " ") if LOST.search(line) and "witness" not in line]
        excused = [(n, round(at)) for n, at, good in young if not good and any(m == n and at - SOON <= t <= at + 8 for m, t in lost)]
        bad = [(n, round(at)) for n, at, good in young if not good and (n, round(at)) not in excused]
        verdict.gate("a stop soon after a start is complete", not bad,
                     f"not complete, and no answer lost: {bad}" if bad else f"{sum(good for *_, good in young)} of {len(young)} within {SOON} s of a start, {len(excused)} after a lost answer")
        verdict.valid("complete stops soon after a start", sum(good for *_, good in young) >= soon, f"{sum(good for *_, good in young)}, {soon} wanted")
    took = [max(a["seconds"].values()) for a in actions if a["what"] == "ready"]
    print(f"from the start command to ready, s: {', '.join(map(str, took))}")
    metric("tenures/start_to_ready_max", round(max(took, default=0) * 1e9), "ns")
    metric("tenures/complete_stops", whole)


def six_deaths(verdict, actions, events, peer_log):
    """The driver's times bound each death. The two signals also share one machine clock."""
    print("six nodes:", [a["action"] for a in actions if a["what"] == "begin"])
    for n, log in events.items():
        wanted = (["start", "kill", -9] if n in "acd" else []) + ["start", "stop", 0]
        got = [e["code"] if e["event"] == "exit" else e["event"] for e in log]
        verdict.gate(f"{n}, signals and exits", got == wanted, str(got))

    def times(what):
        return {a["node"]: a["at_ms"] for a in actions if a["what"] == what}

    kill, dead, start, ready = map(times, ("kill", "kill done", "start", "ready"))
    together = [e["at_ms"] for n in "cd" for e in events[n] if e["event"] == "kill"]
    delta = abs(together[0] - together[1]) if len(together) == 2 else None
    verdict.gate("both on one machine killed together", delta is not None and delta <= 1000, f"{delta} ms apart")
    before = [a for a in actions if a["what"] == "before"]
    [after] = [a for a in actions if a["what"] == "survivors"]
    at, down, back = min(kill["c"], kill["d"]), max(dead["c"], dead["d"]), min(start["c"], start["d"])
    order = (before[0]["at_ms"] <= kill["a"] <= dead["a"] < after["at_ms"] <= start["a"] <= ready["a"]
             <= before[1]["at_ms"] <= at)
    verdict.gate("a back before the machine dies", order and down < back
                 and all(kill[n] <= dead[n] < start[n] <= ready[n] for n in "cd"), str(kill))
    actors = {f"{c}/a{i}" for c, count in SIX.items() for i in range(count)}
    for look, victims in zip(before, ("a", "cd"), strict=True):
        records = look["records"]
        complete = records.keys() == actors and all(owner in events for owner, _ in records.values())
        verdict.gate(f"ownership before {victims}", complete, f"{len(records)} actors")
        for n in victims:
            mine = {a: w for a, (owner, w) in records.items() if owner == n}
            modes = collections.Counter(MODE[a.split("/")[0]] for a in mine)
            named = sum(a.startswith("ledgerh/") and w in events and w != n for a, w in mine.items())
            verdict.valid(f"all modes on {n}", len(modes) == 3 and named, f"{dict(modes)}, {named} witnessed")
    held = [a for a, (owner, _) in before[0]["records"].items() if owner == "a"]
    counts = collections.Counter(after["records"][a][0] for a in held)
    verdict.gate("ownership sampled while a was down", all(n in events for n in counts), f"{len(held)} actors")
    counts.pop("a", None)
    print(f"of five survivors, {len(counts)} took actors of a: {dict(counts)}")
    both = [a for a, (owner, w) in before[1]["records"].items() if a.startswith("ledgerh/") and {owner, w} == {"c", "d"}]
    verdict.valid("owner and witness on the dead machine", bool(both), f"{len(both)} {both}")
    early = {a for duration, a, sent, ack in waits(peer_log) if duration is not None and f"ledgerh/{a}" in both
             and down + 1 <= sent * 1000 <= ack * 1000 < back}
    verdict.gate("a takeover waits for its witness", not early, f"answered while both down: {sorted(early)}")
    return [("a", kill["a"], dead["a"]), ("cd", at, down)]


def again(verdict, faults, class_, actors, took):
    # Action times are rounded down to milliseconds. Skip the millisecond of the last exit.
    for i, (nodes, at, down) in enumerate(faults):
        until = min(at + AGAIN * 1000, faults[i + 1][1] if i + 1 < len(faults) else float("inf"))
        first = {}
        for duration, actor, sent, ack in took:
            if duration is not None and down + 1 <= sent * 1000 <= ack * 1000 <= until:
                first.setdefault(actor, ack - at / 1000)
        missing = sorted(actors - first.keys())
        verdict.gate(f"{class_}, every actor acknowledges within {AGAIN} s after {nodes}", not missing,
                     f"missing: {missing}" if missing else f"last after {max(first.values()):.2f} s")


def first_bucket(verdict, read, actors):
    """The next read (itself checked against every ack) may have caught up."""
    late = bad = 0
    for actor in actors:
        first, next_ = (check.lines_of(read / via, "ledgerh", actor) for via in ("bucket1", "nodes/a"))
        if first is None or next_ is None or first != next_[:len(first)]:
            bad += 1
        else:
            late += len(next_) - len(first)
    verdict.gate("ledgerh, bucket at once", not bad, f"{bad} unreadable or different prefixes, {late} still to upload")


def judge(run, retention, deaths, quick, soon=0, six=False):
    verdict = check.Verdict()
    ids = "abcdef" if six else "abc"
    events = {n: rows(run / f"events-{n}.jsonl") for n in ids}
    actions = rows(run / "actions.jsonl")
    if six:
        faults = six_deaths(verdict, actions, events, run / "logs/ledgerh.log")
    read = run / "read"
    folders = {f"nodes {n}": read / "nodes" / n for n in ids}
    folders["bucket after the stop"] = read / "bucket2"
    answered = True
    for class_, wanted in (SIX if six else ACTORS).items():
        log = run / "logs" / f"{class_}.log"
        batches = {}
        sent, acked, _ = ledger_check.read_logs([log], batches)
        verdict.valid(f"{class_}, all written to", len(set(sent.values())) == wanted, f"{len(set(sent.values()))} of {wanted}")
        all_sent, all_acked, missed = check.with_last(run, class_, sent, acked)
        more = len(all_sent) - len(sent)
        last = more == len(ids) * wanted and not missed
        if six:
            actors = {f"a{i}" for i in range(wanted)}
            expected = {f"last-{n}-{a}": a for a in actors for n in ids}
            last &= all_sent == {**sent, **expected} and set(sent.values()) == actors
            if class_ == "ledgerh":
                first_bucket(verdict, read, actors)
        verdict.gate(f"{class_}, one more write through every node", last,
                     f"{more - len(missed)} of {len(ids) * wanted} acknowledged")
        where = dict(folders) if class_ == "ledgerh" else {"bucket at once": read / "bucket1", **folders}
        for name, folder in where.items():
            writes = (all_sent, all_acked) if name == "bucket after the stop" else (sent, acked)
            summary, problems, silent = check.check_ids(folder, class_, *writes, batches=batches)
            answered &= not silent
            verdict.gate(f"{class_} answers, {name}", not silent, f"not readable: {', '.join(silent)}" if silent else "every actor")
            verdict.gate(f"{class_}, {name}", bool(acked) and not ledger_check.violations(summary, problems),
                         f"{summary['acknowledged']} acknowledged, {summary['acknowledged_missing']} missing, {summary['duplicates']} duplicates, "
                         f"{summary['acknowledged_wrong_seq']} with another number, {summary['present_never_sent']} never sent, {summary['sequence_holes']} holes")
            for problem in problems[:20]:
                print(f"  PROBLEM {problem}")
        took = waits(log)
        if six:
            again(verdict, faults, class_, actors, took)
        long = sorted((a, round(last - at if s is None else s)) for s, a, at, last in took if s is None or s > AGAIN)
        verdict.gate(f"{class_}, every write acknowledged within {AGAIN} s", not long,
                     f"actor and seconds: {long[:9]}" if long else f"the longest took {max((s for s, *_ in took), default=0):.1f} s")
        good = [s for s, *_ in took if s is not None]
        metric(f"tenures/{class_}/acked", len(acked))
        for label, p in (("p50", 0.5), ("p99", 0.99), ("max", 1)):
            metric(f"tenures/{class_}/ack_{label}", round(percentile(good, p) * 1e9), "ns")

    for class_ in (() if six else ("t", "tb")):
        problems, told, cut = flushes(run / "logs" / f"{class_}.log", class_, {"bucket at once": read / "bucket1", **folders})
        if class_ == "t":
            # A strict actor is given up when its flush is cut: the client gets an error.
            cut = sum(1 for _, line in check.logged(run, "an upload was interrupted") if "actor=t/f" in line)
        verdict.gate(f"flush in {class_}: what it said is durable", not problems, "; ".join(problems[:5]) or f"{told} answers")
        verdict.valid(f"flush in {class_}: answers, and flushes cut", told > 0 and cut > 0, f"{told} answers, {cut} cut")
        metric(f"tenures/flush_{class_}/answers", told)
        metric(f"tenures/flush_{class_}/cut", cut)

    if not six:
        check.judge_restores(verdict, run)
    check.judge_all_open(verdict, run, ids)
    check.judge_rule(verdict, run, ids=ids)

    verify = (run / "verify.log").read_text(encoding="utf-8").rstrip()
    whole = verify.endswith("verify-exit=0")
    verdict.gate("cluster verify --deep", whole, verify.splitlines()[-1])
    verdict.gate("whatever verify calls whole answered", answered or not whole, "every actor" if answered else "verify found nothing, and actors did not answer")

    unasked = [(n, e) for n, es in events.items() for e in es if e["event"] == "exit-unasked"]
    verdict.gate("no node stopped by itself", not unasked, str(unasked[:3]) if unasked else "none")
    kills = sum(a["what"] == "kill done" and "exit -9" in a["said"] for a in actions)
    begun, ended = (sum(a["what"] == w for a in actions) for w in ("begin", "end"))
    verdict.valid("deaths", kills == deaths and begun == ended > 0, f"{kills} of {deaths} SIGKILLs, {ended} of {begun} actions done")
    late = [a for a in actions if a["what"] == "not ready in 120 s"]
    verdict.gate("every start ready within 120 s", not late, str(late) if late else "all")
    verdict.valid("run not cut short", not (run / "stopped").exists(), "whole" if not (run / "stopped").exists() else (run / "stopped").read_text(encoding="utf-8").strip())

    if six:
        return verdict
    if (run / "leases.jsonl").exists():
        judge_starts(verdict, run, actions, quick, soon)
    else:
        judge_starts_by_the_clock(verdict, run, actions, quick)

    calls = rows(run / "calls.jsonl") if (run / "calls.jsonl").exists() else []
    before = sum(BEFORE in c["body"] for c in calls if not c["after"])
    calls = [c for c in calls if c["after"]]
    refused = [c for c in calls if BEFORE in c["body"]]
    fine = sum(c["body"].startswith("200:") for c in calls if c["from"] != c["node"])
    verdict.gate("a node that is ready takes its peers' calls", not refused, f"{len(calls)} calls, {len(refused)} refused as signed before the node started; {before} were before it said so")
    metric("tenures/calls_after_ready", len(calls))
    metric("tenures/calls_after_ready_answered", fine)
    if quick:
        verdict.valid("calls to nodes just ready", fine > 0, f"{fine} of {len(calls)} answered by the node")

    used = collections.Counter()
    last = {}
    for a in actions:
        if a["what"] == "early":
            for node, counts in a["nodes"].items():
                if isinstance(counts, dict):
                    # A node that was started again counts from zero.
                    old = last.get(node, {})
                    for outcome, many in counts.items():
                        used[outcome] += many - old.get(outcome, 0) if many >= old.get(outcome, 0) else many
                    last[node] = counts
    verdict.valid("early reads were used in takeovers", used["used"] > 0, str(dict(used)))

    if retention:
        for number, (nodes, good) in enumerate(old_tenures(run, retention), 1):
            verdict.valid(f"old tenures, action {number} on {nodes}", all(n >= 10 for n in good.values()), str(good))
    return verdict


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--retention", type=float)
    cell = parser.add_mutually_exclusive_group(required=True)
    cell.add_argument("--six", action="store_true")
    cell.add_argument("--deaths", type=int, help="the SIGKILLs the cell was meant to have")
    parser.add_argument("--quick-starts", type=int, default=0)
    parser.add_argument("--soon", type=int, default=0)
    args = parser.parse_args()
    try:
        verdict = judge(args.run, args.retention, 3 if args.six else args.deaths, args.quick_starts, args.soon, args.six)
    except (OSError, KeyError, IndexError, ValueError, TypeError, ledger_check.Bad) as error:
        print(f"RESULT FAIL: incomplete or invalid records: {error}")
        return 1
    if verdict.failed:
        print(f"RESULT FAIL: {', '.join(verdict.failed)}" + (f" (and void: {', '.join(verdict.void)})" if verdict.void else ""))
        return 1
    if verdict.void:
        print(f"RESULT VOID: {', '.join(verdict.void)}")
        return 3
    print("RESULT PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
