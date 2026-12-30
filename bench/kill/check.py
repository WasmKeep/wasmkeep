#!/usr/bin/env python3
"""Judges one kill test from its directory (bench/kill/README.md).

    check.py RUN_DIR --kills N

RUN_DIR holds soak.log and soak/samples.csv (the soak harness), events-[abc].jsonl
and node-[abc].log (node.py), owners.jsonl, logs/*.log (the generators) and read/{bucket1,nodes,
bucket2}/ (collect.py). Prints a line per gate, per validity condition and per
number (`soak_metric NAME VALUE UNIT`). Exit 0: every gate passed and the run
is valid; 1: a gate failed; 3: no gate failed, but the run is void. Standard
library only.
"""

import argparse
import collections
import csv
import json
import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import ledger_check  # noqa: E402

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import rule  # noqa: E402

LEDGERS = ("ledger", "ledgerb", "ledgerh")
MODE = {"ledger": "strict", "ledgerb": "batched", "ledgerh": "peer-held", "room": "room", "t": "strict", "tb": "batched",
        "hledger": "strict", "hledgerb": "batched"}
EVERY = 64  # segments between two snapshots
MOST = 2 * EVERY  # more to replay than this fails; more than EVERY is reported


def percentile(values, p):
    """The soak harness's rule (bench/soak_samples.py)."""
    values = sorted(values)
    return values[int((len(values) - 1) * p + 0.5)] if values else 0


class Verdict:
    def __init__(self):
        self.failed, self.void = [], []

    def gate(self, name, good, detail):
        print(f"gate {name}: {'PASS' if good else 'FAIL'}: {detail}")
        if not good:
            self.failed.append(name)

    def valid(self, name, good, detail):
        print(f"valid {name}: {'yes' if good else 'NO, void'}: {detail}")
        if not good:
            self.void.append(name)


def metric(name, value, unit="count"):
    print(f"soak_metric {name} {value} {unit}")


def lines_of(folder, class_, name):
    """An actor's lines as read, or None if it could not be."""
    path = folder / class_ / f"{name}.txt"
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else None


def counters(samples):
    """What the harness's clients were told of each `t` actor: attempts,
    highest value, values told twice."""
    attempts, top = collections.Counter(), collections.Counter()
    told, twice = set(), 0
    for row in samples:
        if row["kind"] not in ("write", "probe"):
            continue
        actor = row["actor"]
        attempts[actor] += 1
        if row["value"]:
            value = int(row["value"])
            twice += (actor, value) in told
            told.add((actor, value))
            top[actor] = max(top[actor], value)
    return attempts, top, twice


def check_counters(folder, attempts, top):
    """Problems of the `t` actors as read into `folder`."""
    held = {}
    for path in (folder / "t").glob("*.txt"):
        words = dict(line.split() for line in path.read_text(encoding="utf-8").splitlines())
        held[path.stem.rpartition("-")[2]] = int(words["durable"])
    problems = []
    for actor, tries in attempts.items():
        if actor not in held:
            if top[actor]:
                problems.append(f"t {actor}: unreadable, {top[actor]} acknowledged")
        elif not top[actor] <= held[actor] <= tries:
            problems.append(f"t {actor}: holds {held[actor]}, {top[actor]} acknowledged, {tries} sent")
    return problems


def check_ids(folder, class_, sent, acked, batches=None):
    """`ledger_check` on one class as read into `folder`, for the actors that
    could be read; and those that could not. An actor that does not answer has
    not lost its writes: it is a failure of its own."""
    exports, silent = {}, []
    for actor in sorted(set(sent.values())):
        lines = lines_of(folder, class_, actor)
        if lines is None:
            silent.append(actor)
        else:
            exports[actor] = [(int(seq), op) for seq, _, op in (line.partition(" ") for line in lines)]
    sent = {op: actor for op, actor in sent.items() if actor in exports}
    acked = {op: entry for op, entry in acked.items() if entry[0] in exports}
    return (*ledger_check.check(sent, acked, exports, batches), silent)


def with_last(run, class_, sent, acked):
    """The class's ids with those of the last writes (extra.py last), and the last
    ones that nobody acknowledged."""
    more, got, _ = ledger_check.read_logs([run / "logs" / f"last-{class_}.log"])
    return {**sent, **more}, {**acked, **got}, sorted(set(more) - set(got))


def longest_silence(log):
    """For each actor, the longest it went without an acknowledgement, in seconds,
    from the first write sent to it to the last attempt made on it."""
    first, last, longest, tried = {}, {}, collections.Counter(), {}
    for _, words in ledger_check.events(log, {}):
        if len(words) < 4:
            continue
        at, actor = float(words[1]), words[2]
        tried[actor] = at
        if words[0] == "sent":
            first.setdefault(actor, at)
        elif words[0] == "ack":
            longest[actor] = max(longest[actor], at - last.get(actor, first.get(actor, at)))
            last[actor] = at
    for actor, at in first.items():
        longest[actor] = max(longest[actor], tried[actor] - last.get(actor, at))
    return longest


def check_tokens(folder, class_, sent, acked):
    """(acknowledged and lost, present twice, present and never sent)."""
    lost = twice = strange = 0
    for actor in set(sent.values()):
        lines = lines_of(folder, class_, actor)
        if lines is None:
            raise ValueError(f"{class_}/{actor} could not be read")
        held = collections.Counter(lines)
        lost += sum(1 for op, (owner, _) in acked.items() if owner == actor and op not in held)
        twice += sum(1 for n in held.values() if n > 1)
        strange += sum(1 for op in held if sent.get(op) != actor)
    return lost, twice, strange


def latencies(path):
    """Milliseconds from an id's first attempt to its first answer; and each
    actor's (sent, answered) times, for the gaps after a kill."""
    sent, took, answered = {}, [], collections.defaultdict(list)
    for _, words in ledger_check.events(path, {}):
        if words[0] == "sent":
            sent[words[3]] = float(words[1])
        elif words[0] == "ack" and words[3] in sent:
            at = float(words[1])
            took.append((at - sent.pop(words[3])) * 1000)
            answered[words[2]].append(at)
    return took, answered


def owned_at(owners, at_ms, app, class_, node):
    """The class's actors that `node` held in the last sample before at_ms."""
    last = None
    for sample in owners:
        if sample["at_ms"] < at_ms and isinstance(sample.get(app), list):
            last = sample
    return [row["actor"].rpartition("/")[2] for row in (last or {}).get(app, [])
            if f"{class_}/" in row["actor"] and (row["owner"] or "").rpartition("-")[2] == node]


def seconds(text):
    """The seconds in a Rust duration: 1.5s, 320ms, 90µs."""
    number, unit = re.fullmatch(r"([\d.]+)(s|ms|µs|ns)", text).groups()
    return float(number) * {"s": 1, "ms": 1e-3, "µs": 1e-6, "ns": 1e-9}[unit]


def logged(run, what):
    """(node, line) for every line of the nodes' logs with these words in it."""
    for node in "abc":
        with open(run / f"node-{node}.log", encoding="utf-8", errors="replace") as log:
            for line in log:
                if what in line:
                    yield node, re.sub(r"\x1b\[[\d;]*m", "", line)


def restores(run):
    """Every restore of an acquired actor that the nodes logged."""
    out = []
    for node, line in logged(run, "restored the acquired actor"):
        found = dict(re.findall(r"(\w+)=\"?([^\s\"]+)", line))
        out.append({"node": node, "actor": found["actor"].removeprefix("default/"), "segments": int(found["segments"]),
                    "seconds": seconds(found["elapsed"])})
    return out


def judge_restores(verdict, run):
    """How much each restore of an acquired actor had to replay (node-[abc].log)."""
    by_mode = collections.defaultdict(list)
    for r in restores(run):
        by_mode[MODE[r["actor"].partition("/")[0]]].append(r)
    for mode, rs in sorted(by_mode.items()):
        most = max(rs, key=lambda r: r["segments"])
        over = [r for r in rs if r["segments"] > EVERY]
        verdict.gate(f"{mode}, segments to replay", most["segments"] <= MOST,
                     f"{len(rs)} restores, {len(over)} over {EVERY}, at most {most['segments']} ({most['actor']} on {most['node']})")
        metric(f"restores/{mode}/count", len(rs))
        metric(f"restores/{mode}/over_{EVERY}", len(over))
        metric(f"restores/{mode}/slowest", round(max(r["seconds"] for r in rs) * 1e9), "ns")
    verdict.valid("restores in every mode", {"strict", "batched", "peer-held"} <= set(by_mode), str({m: len(r) for m, r in by_mode.items()}))


def upgraded(lines):
    """A retry must settle the switch for the very app that timed out."""
    waiting = set(rule.APPS)
    for line in lines:
        for app in rule.APPS:
            if f"{app}:" in line:
                if "not every node has followed" in line or "not switched yet:" in line:
                    waiting.add(app)
                elif "every node goes by the ownership records" in line or "format is already enabled" in line:
                    waiting.discard(app)
    return lines[-1:] == ["upgraded"] and not waiting


def judge_rule(verdict, run, anchors=False, apps=rule.APPS, ids="abc"):
    """Whether the apps went by their ownership records (rule.py)."""
    for name, good, detail in rule.judge(run, anchors, apps, ids):
        verdict.gate(name, good, detail)


def judge_reads(verdict, run, class_, folders):
    """The actors that were only read after their first writes (extra.py reads)."""
    said, acked = collections.defaultdict(list), collections.defaultdict(list)
    for line in (run / "logs" / f"reads-{class_}.log").read_text(encoding="utf-8").splitlines():
        kind, _, actor, *more = line.split()
        if kind == "told":
            said[actor].append(more[0])
        elif kind == "ack":
            acked[actor].append(f"{more[1]}:{more[0]}")
    bad = []
    for actor, whole in acked.items():
        bad += [f"{actor} once said {told[:80]}" for told in set(said[actor]) if told != ",".join(whole)]
        for name, folder in folders.items():
            lines = lines_of(folder, class_, actor)
            if lines is None or [":".join(line.split(" ", 1)) for line in lines] != whole:
                bad.append(f"{actor}, {name}: {'not readable' if lines is None else f'{len(lines)} rows'}")
    answers = sum(map(len, said.values()))
    verdict.gate(f"{class_}, no answer to a read taken back", not bad, "; ".join(bad[:5]) or f"{answers} answers of {len(acked)} actors, each the same")
    covered = len(acked) >= 6 and all(len(writes) == 5 and said[a] for a, writes in acked.items())
    verdict.valid(f"{class_}, actors that are only read", covered, f"{len(acked)} actors, {answers} answers")
    mode = MODE[class_]
    metric(f"kill/{mode}/read_answers", answers)


def judge_all_open(verdict, run, ids="abc"):
    """Every actor that the bucket lists, whatever wrote it, opened by each node."""
    listed = json.loads((run / "read/bucket1/actors.json").read_text(encoding="utf-8"))
    every = [(c, n) for c, names in listed.items() for n in names]
    shut = [f"{c}/{n} on {node}" for node in ids for c, n in every if lines_of(run / "read/nodes" / node, c, n) is None]
    verdict.gate("no actor that a node does not open", bool(every) and not shut, "; ".join(shut[:5]) or f"{len(every)} actors through each node")


def judge(run, wanted_kills):
    verdict = Verdict()
    read = run / "read"
    folders = {"nodes a": read / "nodes/a", "nodes b": read / "nodes/b", "nodes c": read / "nodes/c",
               "bucket after the stop": read / "bucket2"}
    soak = (run / "soak.log").read_text(encoding="utf-8")
    numbers = {name: int(value) for name, value in re.findall(r"^soak_metric soak/(\S+) (\d+) ", soak, re.M)}
    ended = re.search(r"^soak-exit=(\d+)$", soak, re.M)
    verdict.gate("harness", bool(ended) and ended[1] == "0" and bool(numbers),
                 f"the soak harness's own checks, exit {ended[1] if ended else 'none'}")
    for name in ("lost_writes", "duplicate_values", "takeover_reads_stale", "alarms_missed", "failover_never"):
        verdict.gate(name, numbers.get(name) == 0, f"{numbers.get(name, 'not reported')}")

    with open(run / "soak/samples.csv", encoding="utf-8") as source:
        attempts, top, twice = counters(csv.DictReader(source))
    verdict.gate("t values told twice", twice == 0, str(twice))
    for name, folder in {"bucket at once": read / "bucket1", **folders}.items():
        problems = check_counters(folder, attempts, top)
        verdict.gate(f"t, {name}", not problems, "; ".join(problems[:5]) or f"{len(attempts)} actors, none below what was acknowledged")

    for class_ in (*LEDGERS, "room"):
        log = run / "logs" / ("rooms.log" if class_ == "room" else f"{class_}.log")
        batches = {}
        sent, acked, errors = ledger_check.read_logs([log], batches)
        where = dict(folders)
        if class_ != "ledgerh":
            where = {"bucket at once": read / "bucket1", **where}
        if class_ == "room":
            where = {k: v for k, v in where.items() if not k.startswith("nodes")}
        everything = (sent, acked)
        if class_ != "room":
            *everything, missed = with_last(run, class_, sent, acked)
            more = len(everything[0]) - len(sent)
            verdict.gate(f"{class_}, one more write through every node", more == 30 and not missed, f"{more - len(missed)} of 30 acknowledged")
        for name, folder in where.items():
            after = everything if name == "bucket after the stop" else (sent, acked)
            summary, problems, silent = check_ids(folder, class_, *after, batches=batches)
            verdict.gate(f"{class_} answers, {name}", not silent, f"not readable: {', '.join(silent)}" if silent else "every actor")
            detail = (f"{summary['acknowledged']} acknowledged, {summary['acknowledged_missing']} missing, "
                      f"{summary['duplicates']} duplicates, {summary['acknowledged_wrong_seq']} with another number, "
                      f"{summary['present_never_sent']} never sent, {summary['sequence_holes']} holes")
            verdict.gate(f"{class_}, {name}", bool(acked) and not ledger_check.violations(summary, problems), detail)
            for problem in problems[:20]:
                print(f"  PROBLEM {problem}")
        if class_ == "ledgerh":
            late, _, _ = check_ids(read / "bucket1", class_, sent, acked, batches)
            metric("kill/peer-held/acked_not_yet_in_bucket_at_once", late["acknowledged_missing"])
        if class_ == "room":
            for node in "abc":
                bad = []
                for actor in set(sent.values()):
                    said = dict(l.split() for l in lines_of(folders[f"nodes {node}"], class_, actor) or ["stored -1"])
                    rows = len(lines_of(read / "bucket2", class_, actor) or [])
                    if int(said["stored"]) != rows:
                        bad.append(f"{actor}: {said['stored']} stored, {rows} in the bucket")
                verdict.gate(f"room, nodes {node}", not bad, "; ".join(bad) or "as many messages as the bucket")
        silence = longest_silence(log)
        away = {a: round(s) for a, s in silence.items() if s > 120}
        verdict.gate(f"{class_}, every actor acknowledges again within 120 s", not away,
                     f"longest without an acknowledgement, in s: {away}" if away else f"the longest was {max(silence.values(), default=0):.0f} s")
        took, _ = latencies(log)
        mode = MODE[class_]
        metric(f"kill/{mode}/acked", len(acked))
        metric(f"kill/{mode}/not_acked", len(sent) - len(acked))
        metric(f"kill/{mode}/failed_attempts", sum(n for why, n in errors.items() if why != "socket-open"))
        for label, p in (("p50", 0.5), ("p99", 0.99), ("max", 1)):
            metric(f"kill/{mode}/ack_{label}", round(percentile(took, p) * 1e6), "ns")

    for class_ in ("ledger", "ledgerh"):
        judge_reads(verdict, run, class_, folders)
    judge_all_open(verdict, run)
    judge_rule(verdict, run, anchors=True)

    for class_ in LEDGERS:
        mode = MODE[class_]
        sent, acked, _ = ledger_check.read_logs([run / "logs" / f"tokens-{class_}.log"])
        lost, twice, strange = check_tokens(read / "bucket2", class_, sent, acked)
        metric(f"kill/{mode}/plain_acked", len(acked))
        metric(f"kill/{mode}/plain_lost", lost)
        verdict.gate(f"plain in {class_}, never applied twice", twice == 0 and strange == 0,
                     f"{twice} twice, {strange} never sent")
        same = all(lines_of(f, class_, a) == lines_of(read / "bucket2", class_, a)
                   for n, f in folders.items() for a in set(sent.values()))
        verdict.gate(f"plain in {class_}, nodes and bucket agree", same, "same rows" if same else "different rows")

    verify = (run / "verify.log").read_text(encoding="utf-8")
    verdict.gate("cluster verify --deep", verify.rstrip().endswith("verify-exit=0"), verify.strip().splitlines()[-1])

    events = {n: [json.loads(line) for line in open(run / f"events-{n}.jsonl", encoding="utf-8")] for n in "abc"}
    unasked = [(n, e) for n, es in events.items() for e in es if e["event"] == "exit-unasked"]
    verdict.gate("no node stopped by itself", not unasked, str(unasked[:3]) if unasked else "none")
    kills = sorted((e["at_ms"], n) for n, es in events.items() for e in es if e["event"] == "kill")
    sigkilled = sum(1 for es in events.values() for e in es if e["event"] == "exit" and e["code"] == -9)
    verdict.valid("kills", len(kills) == sigkilled == numbers.get("kills") and len(kills) >= wanted_kills,
                  f"{len(kills)} sent, {sigkilled} ended by SIGKILL, {numbers.get('kills')} counted, {wanted_kills} wanted")
    metric("kill/kills", len(kills))
    for name in ("writes_acked", "plain_writes_acked", "failover_actors", "alarms_fired", "takeover_reads_ok"):
        verdict.valid(name, numbers.get(name, 0) > 0, str(numbers.get(name)))

    if (run / "upgrade.log").exists():
        # The nodes began with an earlier version and came back as another one by one.
        told = (run / "upgrade.log").read_text(encoding="utf-8").splitlines()
        ran = {n: [e.get("binary") for e in es if e["event"] == "start"] for n, es in events.items()}
        rolled = all(len(b) > 1 and b[0] != b[1] and len(set(b[1:])) == 1 for b in ran.values())
        done = upgraded(told)
        verdict.gate("upgraded and finalized under load", done, "upgraded" if done else "no confirmed switch for both apps")
        verdict.valid("each node began with the version before", rolled, "yes" if rolled else str(ran))

    judge_restores(verdict, run)
    owners = [json.loads(line) for line in open(run / "owners.jsonl", encoding="utf-8")]
    for class_ in (*LEDGERS, "room"):
        mode = MODE[class_]
        app = "kill/held" if class_ == "ledgerh" else "kill/main"
        _, answered = latencies(run / "logs" / ("rooms.log" if class_ == "room" else f"{class_}.log"))
        held, hit, gaps = 0, 0, []
        for at, node in kills:
            actors = [a for a in owned_at(owners, at, app, class_, node) if a in answered]
            held += len(actors)
            hit += bool(actors)
            for actor in actors:
                # One second for the answers already on their way.
                after = [t for t in answered[actor] if t * 1000 > at + 1000]
                if after:
                    gaps.append(min(after) * 1000 - at)
        verdict.valid(f"{class_} on killed nodes", 2 * hit >= len(kills), f"{held} actors over {hit} of {len(kills)} kills")
        metric(f"kill/{mode}/taken_over", held)
        for label, p in (("p50", 0.5), ("p99", 0.99), ("max", 1)):
            metric(f"kill/{mode}/first_ack_after_kill_{label}", round(percentile(gaps, p) * 1e6), "ns")

    peer = 0
    for page in (run / "soak").glob("metrics-before-kill*.txt"):
        levels = re.findall(r'^wasmkeep_witness_tenures\{[^}]*level="peer"[^}]*\} (\d+)', page.read_text(encoding="utf-8"), re.M)
        peer += any(int(n) for n in levels)
    verdict.valid("peer-held was at its level", 2 * peer >= len(kills), f"on the node about to die at {peer} of {len(kills)} kills")
    page = (run / "page.log").read_text(encoding="utf-8").split("\n") if (run / "page.log").exists() else []
    good = sum(1 for line in page if line.endswith(" 200"))
    verdict.valid("run not cut short", not (run / "stopped").exists(), f"the other service answered {good} of {sum(map(bool, page))} times")
    return verdict


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--kills", type=int, required=True, help="the kills the run was meant to have")
    args = parser.parse_args()
    verdict = judge(args.run, args.kills)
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
