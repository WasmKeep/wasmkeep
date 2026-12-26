#!/usr/bin/env python3
"""Judges the rounds of pairs.py by the gates of
bench/results/2026-12-24-v0.18.3-two-nodes-lost/gates.md.

    pairs_check.py DIR [--back 10 --gone 10 --late 10]

Prints each round, its failed lines (numbered as in the gates) and the totals.
Exit 0: passed; 1: a gate failed; 3: none failed, but the test is void. Standard
library only.
"""

import argparse
import collections
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from pairs import HELD, both_lost  # noqa: E402

AFTER = "after the loss was accepted"
HELD_THEN = "bucket after the kills"


def judge(out):
    """One round: (problems as (line, text), why it is void or None, numbers)."""
    problems, void = [], None
    first = min(k["before"] for k in out["kills"])
    first_sure = min(k["after"] for k in out["kills"])
    both = both_lost(out)
    ops = collections.defaultdict(dict)
    for op in out["ops"]:
        ops[op["actor"]][op["id"]] = op
    acked = {a: {i: o for i, o in by.items() if o["acked"]} for a, by in ops.items()}
    probe = f"w{out['round']}-wait-"
    accepted = out["ending"] in ("gone", "late")
    numbers = {"both": len(both), "lost": 0, "actors_that_lost": 0, "oldest_lost_ms": 0, "widest_loss_ms": 0, "numbers_given_twice": 0, "waited_with_one": 0}

    if max(k["after"] for k in out["kills"]) - first > 1:
        void = "the kills are more than 1 s apart"
    recent = [o for a in both for o in acked[a].values() if first_sure - 1 <= o["acked"] <= first_sure]
    if not recent:
        void = void or "no actor that lost both was being written to"

    # 1. No answer without the writes.
    answered = collections.defaultdict(list)
    for actor, _, done, kind, status, node in out["wait"]:
        if status == 200:
            answered[actor].append((done, kind, node))
    for actor in both:
        if answered[actor]:
            problems.append((1, f"{actor}: answered 200 to a {answered[actor][0][1]} while its two nodes were dead"))
    numbers["waited_with_one"] = sum(1 for a in out["actors"] if a not in both and not answered[a])

    lost = {}
    for label, reading in out["readings"].items():
        # What failed to be read. In the wait only the bucket can be.
        for error in reading["errors"]:
            problems.append((8, f"{label}: {error}"))
        for actor in out["actors"]:
            held = reading["rows"].get(actor)
            if held is None:
                continue
            ids, seqs = [i for _, i in held], [s for s, _ in held]
            # 7. Nothing doubles.
            if len(set(ids)) != len(ids) or seqs != list(range(1, len(seqs) + 1)):
                problems.append((7, f"{label}, {actor}: an id or a number twice, or a hole"))
            strange = [i for i in ids if i not in ops[actor]]
            if strange:
                problems.append((7, f"{label}, {actor}: never sent: {strange[:5]}"))
            if label == HELD_THEN and actor.startswith(HELD):
                # Its takeover, or its wait, may still owe what a witness holds.
                continue
            due = {i for i, o in acked[actor].items() if o["acked"] < reading["at"]}
            missing = due - set(ids)
            if actor in both and accepted:
                if label == AFTER:
                    then = [r for r in out["readings"][HELD_THEN]["rows"].get(actor, [])]
                    now = [r for r in held if not r[1].startswith(probe)]
                    # 3. Exactly what the bucket held.
                    if now != then:
                        problems.append((3, f"{actor}: holds {len(now)} rows, the bucket held {len(then)}"))
                    lost[actor] = missing
                    for i in missing:
                        age = first_sure - acked[actor][i]["acked"]
                        numbers["oldest_lost_ms"] = max(numbers["oldest_lost_ms"], round(age * 1000))
                    # 4. Only what may be lost: 2 s of writes, the newest.
                    if missing:
                        gone = sorted((acked[actor][i] for i in missing), key=lambda o: o["seq"])
                        ahead = gone[-1]["sent"] - gone[0]["acked"]
                        numbers["widest_loss_ms"] = max(numbers["widest_loss_ms"], round((gone[-1]["acked"] - gone[0]["acked"]) * 1000))
                        if ahead > 2:
                            problems.append((4, f"{actor}: the writes lost span {ahead:.3f} s"))
                    if missing and min(acked[actor][i]["seq"] for i in missing) <= max(
                            (s for s, i in then if i in acked[actor]), default=0):
                        problems.append((4, f"{actor}: an older write is lost and a newer one is there"))
                else:
                    # 5. What was lost stays lost, and nothing else goes.
                    back = lost.get(actor, set()) & set(ids)
                    if back:
                        problems.append((5, f"{label}, {actor}: came back after the loss was accepted: {sorted(back)[:5]}"))
                    if missing - lost.get(actor, set()):
                        problems.append((3, f"{label}, {actor}: lost after the loss was accepted: {sorted(missing - lost.get(actor, set()))[:5]}"))
            elif missing:
                # 2. and 6.
                line = 2 if actor in both else 6
                problems.append((line, f"{label}, {actor}: {len(missing)} acknowledged and missing: {sorted(missing)[:5]}"))
            wrong = [i for s, i in held if i in due and acked[actor][i]["seq"] != s]
            if wrong:
                problems.append((7, f"{label}, {actor}: another number than was acknowledged: {wrong[:5]}"))

    if accepted and AFTER not in out["readings"]:
        problems.append((8, "nothing was read after the loss was accepted"))
    numbers["lost"] = sum(map(len, lost.values()))
    numbers["actors_that_lost"] = sum(1 for m in lost.values() if m)
    for actor, missing in lost.items():
        given = {acked[actor][i]["seq"] for i in missing}
        numbers["numbers_given_twice"] += sum(1 for i, o in acked[actor].items() if i not in missing and o["seq"] in given)
    # 8. The wait ends: the writes after the ending were taken.
    for actor in out["actors"]:
        more = [o for i, o in ops[actor].items() if "-more-" in i]
        if not any(o["acked"] for o in more):
            problems.append((8, f"{actor}: no write accepted after the ending"))
    # From 0.19 it ends with 1 for an actor that waits for a lost witness, as here; from
    # 0.20 with 3 for one whose witness is live, which says nothing of this ending.
    found = [o for o in out["operator"] or [] if o["words"][:2] == ["cluster", "verify"] and o["exit"] not in (0, 3)]
    if any(o["exit"] != 1 or "down until the witness is back" not in o["stdout"] or "problems found" in o["stdout"] for o in found):
        problems.append((8, "cluster verify found something"))
    return problems, void, numbers


def judge_end(run):
    """The end of the cell (end.sh): every actor read everywhere, and `verify`."""
    problems = [f"could not be read: {path.relative_to(run)}" for path in sorted((run / "read").rglob("*.error"))]
    for folder in ("bucket1", "bucket2", "nodes/a", "nodes/b", "nodes/c"):
        if not any((run / "read" / folder).rglob("*.txt")):
            problems.append(f"no reading: {folder}")
    if not (run / "verify.log").read_text(encoding="utf-8").rstrip().endswith("verify-exit=0"):
        problems.append("cluster verify --deep")
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("dir", type=pathlib.Path)
    for ending in ("back", "gone", "late"):
        parser.add_argument(f"--{ending}", type=int, default=10)
    args = parser.parse_args()
    valid, hard, failed, total = collections.Counter(), 0, 0, collections.Counter()
    print("round,ending,pair,verdict,actors_that_lost_both,actors_that_lost_writes,writes_lost,oldest_lost_ms,widest_loss_ms,numbers_given_twice")
    for path in sorted(args.dir.glob("round-*.json")):
        out = json.loads(path.read_text(encoding="utf-8"))
        if "harness" in out:
            print(f"{out['round']},{out['ending']},{out['pair']},VOID: {out['harness']}")
            continue
        problems, void, n = judge(out)
        verdict = "FAIL" if problems else f"VOID: {void}" if void else "PASS"
        print(f"{out['round']},{out['ending']},{out['pair']},{verdict},{n['both']},{n['actors_that_lost']},{n['lost']},{n['oldest_lost_ms']},{n['widest_loss_ms']},{n['numbers_given_twice']}")
        for line, text in problems[:12]:
            print(f"  gate {line}: {text}")
        failed += bool(problems)
        if not void:
            valid[out["ending"]] += 1
            hard += bool(n["lost"])
        total.update({k: v for k, v in n.items() if not k.endswith("_ms")})
        total["acknowledged"] += sum(1 for o in out["ops"] if o["acked"])
    print("totals:", ", ".join(f"{k} {v}" for k, v in total.items()))
    # Rounds run by pairs.sh have the end that every cell has.
    ended = judge_end(args.dir) if (args.dir / "read").is_dir() else []
    for problem in ended[:12]:
        print(f"  end: {problem}")
    if failed or ended:
        print(f"RESULT FAIL: {failed} rounds, {len(ended)} problems at the end")
        return 1
    if (args.dir / "stopped").exists():
        print(f"RESULT VOID: {(args.dir / 'stopped').read_text(encoding='utf-8').strip()}")
        return 3
    short = [e for e in ("back", "gone", "late") if valid[e] < getattr(args, e)]
    wanted = (args.gone + args.late) * 3 // 4
    if not valid or short or hard < wanted:
        print(f"RESULT VOID: valid rounds {dict(valid)}, {hard} lost an acknowledged write, {wanted} wanted")
        return 3
    print(f"RESULT PASS: valid rounds {dict(valid)}, {hard} of them lost an acknowledged write")
    return 0


if __name__ == "__main__":
    sys.exit(main())
