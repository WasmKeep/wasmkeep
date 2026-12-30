#!/usr/bin/env python3
"""Judges the rounds of pairs.py by the gates of
bench/results/2026-12-24-v0.18.3-two-nodes-lost/gates.md, and the rounds `hung` and
`told` by those of PLAN.md, "Uploads that hang" and "What a read said stands".

    pairs_check.py DIR [--back 10 --gone 10 --late 10 --hung 0 --told 0]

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
import rule  # noqa: E402
from pairs import HELD, both_lost, given_up  # noqa: E402

AFTER = "after the loss was accepted"
HELD_THEN = "bucket after the kills"
# A `hung` round: by when an actor answers once the bucket takes uploads again, and the
# lease writes that a node may miss without its lease running out.
SOON, MISSED = 60, 1
# A `told` round is about at least so many actors.
ENOUGH = 4


def judge_hung(out):
    """A round in which a node's uploads hung and the witness alone was killed."""
    problems = []
    ops = collections.defaultdict(dict)
    for op in out["ops"]:
        ops[op["actor"]][op["id"]] = op
    acked = {a: {i: o for i, o in by.items() if o["acked"]} for a, by in ops.items()}
    let_go, then = out["let go"], out["readings"]["bucket while it hung"]["rows"]
    # The actors that this is about: given up with acknowledged writes the bucket lacked.
    lacked = {a: {i for i, o in acked[a].items() if o["acked"] < let_go} - {i for _, i in then.get(a, [])} for a in given_up(out) if a in then}
    about = {a: ids for a, ids in lacked.items() if ids}
    refused = {a: {i for i, o in ops[a].items() if not o["acked"] and o["why"].startswith("http-") and o["sent"] < let_go} for a in about}
    took = {}

    # 1. Each answers soon, its witness dead, and with everything.
    for actor in about:
        at, node, _, _, held = out["answers"].get(actor, [None, "?", None, 0, []])
        if at is None or at - let_go > SOON:
            problems.append((1, f"{actor}, asked through {node}: " + ("never answered" if at is None else f"answered after {at - let_go:.1f} s")))
        else:
            took[actor] = at - let_go
        if at is not None and (missing := {i for i, o in acked[actor].items() if o["acked"] < let_go} - {i for _, i in held}):
            problems.append((2, f"{actor}: the first answer lacks {len(missing)} acknowledged writes: {sorted(missing)[:5]}"))
    for label, reading in out["readings"].items():
        # An actor of which nothing had landed yet cannot be read while it hangs.
        for error in reading["errors"] if label != "bucket while it hung" else ():
            problems.append((6, f"{label}: {error.strip()}"))
        for actor in out["actors"]:
            held = reading["rows"].get(actor)
            if held is None:
                continue
            ids, seqs = [i for _, i in held], [s for s, _ in held]
            # 4. Once, and nothing else.
            if len(set(ids)) != len(ids) or seqs != list(range(1, len(seqs) + 1)):
                problems.append((4, f"{label}, {actor}: an id or a number twice, or a hole"))
            if strange := [i for i in ids if i not in ops[actor]]:
                problems.append((4, f"{label}, {actor}: never sent: {strange[:5]}"))
            # 3. What was refused stays away.
            if back := refused.get(actor, set()) & set(ids):
                problems.append((3, f"{label}, {actor}: answered with an error, and there: {sorted(back)[:5]}"))
            if label == "bucket while it hung":
                continue
            # 2. and 5. Every acknowledged write, of every actor.
            due = {i for i, o in acked[actor].items() if o["acked"] < reading["at"]}
            if missing := due - set(ids):
                line = 2 if actor in about else 5
                problems.append((line, f"{label}, {actor}: {len(missing)} acknowledged and missing: {sorted(missing)[:5]}"))
            if wrong := [i for s, i in held if i in due and acked[actor][i]["seq"] != s]:
                problems.append((4, f"{label}, {actor}: another number than was acknowledged: {wrong[:5]}"))
    # 6. Every actor takes writes again, before the witness is back.
    for actor in out["actors"]:
        if not any(o["acked"] and o["acked"] < out["started"] for i, o in ops[actor].items() if "-more-" in i):
            problems.append((6, f"{actor}: no write accepted while the witness was dead"))
    # 7. `verify` with everything stopped.
    if not out["operator"] or out["operator"][-1]["exit"]:
        problems.append((7, "cluster verify at the end"))

    void = None
    missed = out["counters"][-1].get("wasmkeep_node_lease_failures_total", 0) - out["counters"][0].get("wasmkeep_node_lease_failures_total", 0)
    if out["ready"] or missed > MISSED:
        void = f"the lease of {out['owner']} may have run out: not ready {len(out['ready'])} times, {missed} lease writes failed"
    elif not out["relay"]["total"]:
        void = "no upload was held"
    elif not about:
        void = "no actor was given up with an acknowledged write that the bucket lacked"
    elif not any(refused.values()):
        void = "no write of such an actor was answered with an error"
    numbers = {"given_up": len(about), "of_the_third": sum(1 for a in took if out["answers"][a][1] != out["owner"]),
               "only_kept": sum(map(len, about.values())), "refused_writes": sum(map(len, refused.values())),
               "slowest_answer_ms": round(1000 * max(took.values(), default=0))}
    return problems, void, numbers


def judge_told(out):
    """A round in which an upload of a dead node lands after another one answered a read."""
    problems, third = [], out["third"]
    ops = collections.defaultdict(dict)
    for op in out["ops"]:
        # A retry cannot move the first acknowledgement past a read.
        by_id = ops[op["actor"]]
        first = by_id.get(op["id"])
        if not first or not first["acked"] or (op["acked"] and op["acked"] < first["acked"]):
            by_id[op["id"]] = op
    landed = {}
    for late in out["late"].get(out["pair"][1], []):
        actor = "/".join(late["path"].partition("/actors/")[2].split("/")[:2])
        if late["status"] == 200:
            landed[actor] = late["at"]
    # The actors that this is about: the third node told the first upload, and then the
    # second landed, which was built without it.
    about = {a for a, said in out.get("told", {}).items() if said and said[2] == third and any(i.endswith("-first") for _, i in said[3])
             and landed.get(a, 0) > said[1]}

    def acknowledged(label, actor, at, held):
        due = {i for i, o in ops[actor].items() if o["acked"] and o["acked"] < at}
        if missing := due - {i for _, i in held}:
            problems.append((2, f"{label}, {actor}: {len(missing)} acknowledged and missing: {sorted(missing)[:5]}"))
        if wrong := [i for n, i in held if ops[actor].get(i, {}).get("acked") and ops[actor][i]["seq"] != n]:
            problems.append((3, f"{label}, {actor}: another number than was acknowledged: {wrong[:5]}"))

    for actor in out["actors"]:
        for word in ("between", "told"):
            if answer := out.get(word, {}).get(actor):
                acknowledged(word, actor, answer[0], answer[3])
            else:
                problems.append((4, f"{actor}: no answer from the node that was asked ({word})"))
    expected = {"bucket after the late upload", "bucket at the end"}
    expected.update(f"after the late upload, node {n}" for n in out["pair"])
    expected.update(f"back, node {n}" for n in "abc")
    readings = out.get("readings", {})
    for label in sorted(expected - readings.keys()):
        problems.append((4, f"{label}: no reading"))
    for label, reading in readings.items():
        for error in reading["errors"]:
            problems.append((4, f"{label}: {error.strip()}"))
        for actor in out["actors"]:
            held = reading["rows"].get(actor)
            if held is None:
                problems.append((4, f"{label}, {actor}: no reading"))
                continue
            ids, seqs = [i for _, i in held], [s for s, _ in held]
            # 1. What a reader was told stands, and only later writes come after it.
            told = (out.get("told", {}).get(actor) or [0, 0, "", []])[3]
            if held[:len(told)] != told:
                problems.append((1, f"{label}, {actor}: a read had said {[i for _, i in told][-2:]}, and now it is {ids[max(0, len(told) - 2):][:3]}"))
            elif told and (more := [i for i in ids[len(told):] if "-more-" not in i]):
                problems.append((1, f"{label}, {actor}: written before the read, and not in its answer: {more[:3]}"))
            acknowledged(label, actor, reading["at"], held)
            # 3. Once, and nothing else.
            if len(set(ids)) != len(ids) or seqs != list(range(1, len(seqs) + 1)):
                problems.append((3, f"{label}, {actor}: an id or a number twice, or a hole"))
            if strange := [i for i in ids if i not in ops[actor]]:
                problems.append((3, f"{label}, {actor}: never sent: {strange[:5]}"))
    # 5. Every actor takes writes again, before the third node is back.
    for actor in out["actors"]:
        if not any(o["acked"] and o["acked"] < out["started"] for i, o in ops[actor].items() if "-more-" in i):
            problems.append((5, f"{actor}: no write accepted while the third node was gone"))
    # 6. `verify` with everything stopped.
    commands = out.get("operator", [])
    verified = [o.get("words") for o in commands if o.get("exit") == 0]
    if len(verified) != len(commands) or any(["cluster", "verify", "--app", app] not in verified for app in rule.APPS):
        problems.append((6, "cluster verify at the end"))
    # 7. By the ownership record, and not by luck.
    counts = out["rule"]
    wrote = counts["after"].get("ownership_anchors_total/written", 0) - counts["before"].get("ownership_anchors_total/written", 0)
    left = sum(c.get("restore_late_objects_total", 0) for c in counts["then"])
    if wrote < len(about):
        problems.append((7, f"{len(about)} actors, and the third node wrote {wrote} records before it answered"))
    if left < len(about):
        problems.append((7, f"{len(about)} actors, and {left} late uploads were left out"))
    void = None if len(about) >= ENOUGH else f"only {len(about)} actors had a late upload land after a read that it contradicts"
    return problems, void, {"about": len(about), "anchors": wrote, "late_left_out": left}


def judge(out):
    """One round: (problems as (line, text), why it is void or None, numbers)."""
    if out["ending"] == "told":
        return judge_told(out)
    if out["ending"] == "hung":
        return judge_hung(out)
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
    parser.add_argument("--hung", type=int, default=0)
    parser.add_argument("--told", type=int, default=0)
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
        if out["ending"] in ("hung", "told"):
            print(f"{out['round']},{out['ending']}-{out['how']},{out['pair']},{verdict}: " + ", ".join(f"{k} {v}" for k, v in n.items()))
        else:
            print(f"{out['round']},{out['ending']},{out['pair']},{verdict},{n['both']},{n['actors_that_lost']},{n['lost']},{n['oldest_lost_ms']},{n['widest_loss_ms']},{n['numbers_given_twice']}")
        for line, text in problems[:12]:
            print(f"  gate {line}: {text}")
        failed += bool(problems)
        if not void:
            valid[out["ending"]] += 1
            hard += bool(n.get("lost"))
        total.update({k: v for k, v in n.items() if not k.endswith("_ms")})
        total["acknowledged"] += sum(1 for o in out["ops"] if o["acked"])
    print("totals:", ", ".join(f"{k} {v}" for k, v in total.items()))
    # Rounds run by pairs.sh have the end that every cell has.
    ended = judge_end(args.dir) if (args.dir / "read").is_dir() else []
    for name, good, detail in rule.judge(args.dir):
        print(f"{name}: {'yes' if good else 'NO'}: {detail}")
        if not good:
            ended.append(f"{name}: {detail}")
    for problem in ended[:12]:
        print(f"  end: {problem}")
    if failed or ended:
        print(f"RESULT FAIL: {failed} rounds, {len(ended)} problems at the end")
        return 1
    if (args.dir / "stopped").exists():
        print(f"RESULT VOID: {(args.dir / 'stopped').read_text(encoding='utf-8').strip()}")
        return 3
    short = [e for e in ("back", "gone", "late", "hung", "told") if valid[e] < getattr(args, e)]
    wanted = (args.gone + args.late) * 3 // 4
    if not valid or short or hard < wanted:
        print(f"RESULT VOID: valid rounds {dict(valid)}, {hard} lost an acknowledged write, {wanted} wanted")
        return 3
    print(f"RESULT PASS: valid rounds {dict(valid)}, {hard} of them lost an acknowledged write")
    return 0


if __name__ == "__main__":
    sys.exit(main())
