#!/usr/bin/env python3
"""Judge a live-owner trial independently from its saved trial.json."""
import datetime
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import ledger_check

CLASSES = ("ledger", "ledgerb", "ledgerh")
ROUNDS = {"paused": [4, 11, 17, 32], "clock": [3000, -3000, 30000, -30000, 3600000, -3600000, "drift", "rewind"]}


def measured(status, ms):
    nodes = {n["id"]: n for n in status["nodes"]}
    if set(nodes) != set("abc") or not all(nodes[n]["live"] for n in "bc"):
        return False
    a = nodes["a"]
    age = status["read_at_ms"] - a["written_at_ms"]
    return (a["lease"] == "live" and a["clock_ms"] is not None and abs(a["clock_ms"] - ms) < 1000
            and -500 < age + ms < 2500 and (ms <= 0 or a["ahead_ms"] > 1000))


def proof_errors(proof):
    if (proof["info"]["pid"] != proof["pid"] or proof["info"]["exit"] is not None
            or [c["ms"] for c in proof["changes"]] != [5000, 0]
            or any(c["pid"] != proof["pid"] for c in proof["changes"])
            or not any(measured(s, 5000) for s in proof["samples"])
            or not measured(proof["samples"][-1], 0)):
        return ["serving binary did not follow offset"]
    if not any("this node's clock" in line and "lease allows" in line for line in proof["info"]["diagnostics"]):
        return ["no local clock warning"]
    if not any("node leases dated ahead" in line and "live=a (" in line
               for peer in proof["peers"] for line in peer["diagnostics"]):
        return ["no peer warning for a"]
    return []


def clock_errors(r):
    fault = r["fault"]
    changes = r["changes"]
    ramp = list(range(100, 3001, 100))
    expected = ramp if fault == "drift" else [fault]
    errors = []
    if ([c["ms"] for c in changes] != expected + [0] or any(c["pid"] != r["pid"] for c in changes)
            or (fault == "drift" and any(y["at"] - x["at"] < 0.45 for x, y in zip(changes, changes[1:])))):
        errors.append("step or drift on wrong process, missing or too fast")
    if fault == "drift":
        intermediate = [n["clock_ms"] for s in r["samples"][:2] for n in s["nodes"] if n["id"] == "a"]
        if len(intermediate) != 2 or not (0 < intermediate[0] < intermediate[1] < 2600):
            errors.append("no rising intermediate clock measurements")
    ms = expected[-1]
    matching = [s for s in r["samples"] if measured(s, ms)]
    if not matching or not measured(r["samples"][-1], 0):
        return errors + ["shift or recovery absent in heartbeat"]
    status = matching[-1]
    a = next(n for n in status["nodes"] if n["id"] == "a")
    if a["live"] != (ms > -10000):
        errors.append("wrong lease liveness")
    warnings = status["warnings"]
    direction = "ahead of" if ms > 0 else "behind"
    if a["live"] and not any(w.startswith("the clock of a is ") and direction in w for w in warnings):
        errors.append("missing clock warning")
    if ms > 0 and not any("node leases dated ahead of this clock: a (" in w for w in warnings):
        errors.append("missing future lease warning")
    return errors


def pause_errors(r):
    fault = r["fault"]
    duration = 20 if fault == "rewind" else fault
    errors = []
    if r["pause_pid"] != r["pid"] or r["resume_pid"] != r["pid"]:
        errors.append("different process resumed")
    elapsed = r["resume"] - r["paused"]
    if not duration - 0.05 <= elapsed <= (46 if fault == "rewind" else duration + 1):
        errors.append(f"pause {elapsed:.2f}s outside round")
    lease = next(n for n in r["stopped_status"]["nodes"] if n["id"] == "a")
    if lease["lease"] != ("fenced" if duration > 15 else "live"):
        errors.append("wrong lease state before resume")
    if duration == 32:
        before, stopped = r["upload"], r["stopped_upload"]
        if not all(u["held"] > 0 and u["how"] == "late" for u in (before, stopped)):
            errors.append("no segment held across stop")
        # The relay numbers held PUTs in order. A later one cannot stand in
        # for one already waiting when the process was paused.
        first = max(u["total"] - u["held"] for u in (before, stopped))
        if not any(first < a["id"] <= before["total"] and a["status"] == 200
                   and r["paused_wall"] < a["at"] < r["resume_wall"] for a in r.get("answered", [])):
            errors.append("no held upload landed during pause")
    if fault == "rewind" and not any(c["ms"] == -3600000 and c["pid"] == r["pid"]
                                    and r["paused"] < c["at"] < r["resume"] for c in r["changes"]):
        errors.append("no rewind")
    after = r["after"]
    if fault == "rewind":
        # Even on the way out the serving process must have seen the step.
        dated = [datetime.datetime.fromisoformat(line.split()[0]).timestamp()
                 for line in after["diagnostics"] if "a peer fenced it" in line and line[:1].isdigit()]
        if not any(abs(t + 3600 - r["resume_wall"]) < 2 for t in dated):
            errors.append("rewind absent at fence")
    if after["exit"] is not None:
        if (duration < 15 or after["exit"] != 1 or after["pid"] == r["healthy"]["pid"]
                or not any("a peer fenced it" in line for line in after["diagnostics"])):
            errors.append("unexplained exit")
    return errors


def taken(r, actor, until):
    records = [s[actor] for s in r["records"]]
    peers = {s["owner"] for s in records if r["paused"] < s["at"] < until
             and s["generation"] > r["initial"][actor]["generation"] and s["owner"] in ("b", "c")}
    return any(o["actor"] == actor and o.get("status") == 200 and o["owner"] in peers
               and r["paused"] < o["done"] < until for o in r["ops"])


def owner_errors(r, actor):
    ops = [o for o in r["ops"] if o["actor"] == actor]
    saved = [o for o in ops if o["status"] == 200]
    initial = r["initial"][actor]
    errors = []
    if initial["owner"] != "a" or not any(o["phase"] == "seed" and o["owner"] == "a" for o in saved):
        errors.append("not owned by a")
    if actor.startswith("ledgerh/") and not any(
            s[actor]["owner"] == "a" and s[actor]["witness"] in ("b", "c") for s in r["records"]):
        errors.append("no named witness observed on a")
    if any(o["owner"] not in ("a", "b", "c") for o in saved):
        errors.append("unknown answering node")
    if len({o["seq"] for o in saved}) != len(saved):
        errors.append("number handed out twice")
    if not all(any(o["phase"] == "load" and o["via"] == n and o["sent"] < r["recovered"]
                   and o["done"] > r["begin"] for o in ops) for n in "ab"):
        errors.append("no load during fault")
    others = [s[actor] for s in r["records"] if s[actor]["owner"] in ("b", "c")]
    answers = [o["done"] for o in saved if o["owner"] in ("b", "c")]
    # Client completion, even for a request already at a before SIGSTOP.
    takeover = min(answers + [s["at"] for s in others], default=float("inf"))
    for o in saved:
        if o["owner"] == "a" and o["done"] >= takeover:
            # Only the final probes, after all old requests have finished,
            # can follow a fresh wake. Require a newer record *before* sending.
            latest = r.get("before_last", {}).get(actor)
            if (o["phase"] == "last" and latest and latest["owner"] == "a"
                    and takeover < latest["at"] <= o["sent"]
                    and latest["generation"] > max([initial["generation"]] + [s["generation"] for s in others])):
                continue
            errors.append(f"old owner acknowledged {o['id']} after takeover")
    if "paused" in r:
        if not any(o["via"] == "a" and o["sent"] < r["resume"] <= o["done"] for o in ops):
            errors.append("no outstanding client at resume")
        if r["resume"] - r["paused"] > 15:
            if not taken(r, actor, r["resume"]):
                errors.append("no proven takeover before resume")
        elif takeover < r["resume"]:
            errors.append("early takeover")
    if not any(o["phase"] == "load" and o["via"] == "a" and r["recovered"] <= o["sent"]
               and o["done"] <= r["recovered"] + 120 for o in saved):
        errors.append("no write after fault")
    if sorted(o["via"] for o in saved if o["phase"] == "last") != list("abc"):
        errors.append("last writes failed")
    return errors


def alarm_errors(alarm, reads):
    polls = alarm["polls"]
    if (alarm["arm"] != [200, "a", "ok"] or alarm["check"] != [200, "a", str(alarm["due"])]
            or not polls or polls[0][-1] != 0 or polls[-1][-1] < 1):
        return ["alarm not observed armed and delivered"]
    if any(not isinstance(v, int) or v < 1 for v in reads):
        return ["missing fired alarm"]
    return []


def judge(data):
    cell, rounds = data["cell"], data["rounds"]
    errors = []
    if [(r["index"], r["fault"]) for r in rounds] != list(enumerate(ROUNDS[cell])):
        errors.append("incomplete rounds")
    if cell == "clock":
        errors.extend(proof_errors(data["proof"]))
    for r in rounds:
        fault = r["fault"]
        issues = pause_errors(r) if cell == "paused" or fault == "rewind" else clock_errors(r)
        if r["healthy"]["exit"] is not None or not r["records"]:
            issues.append("no recovery or owner observations")
        if r["actors"] != [f"{c}/r{r['index']}" for c in CLASSES]:
            issues.append("wrong ledger set")
        for actor in r["actors"]:
            issues.extend(f"{actor}: {e}" for e in owner_errors(r, actor))
        if cell == "clock":
            alarm = r["alarm"]
            if alarm["actor"] != f"t/r{r['index']}" or r["pid"] != data["proof"]["pid"]:
                issues.append("wrong alarm actor or clock process")
            issues.extend(alarm_errors(alarm, [d[alarm["actor"]] for d in data["reads"].values()]))
        errors.extend(f"{fault}: {e}" for e in issues)
    ops = [o for r in rounds for o in r["ops"]]
    if len(set(o["id"] for o in ops)) != len(ops):
        errors.append("reused request id")
    for via in ("bucket1", "a", "b", "c", "bucket2"):
        subset = [o for o in ops if via == "bucket2" or o["phase"] != "last"]
        sent = {o["id"]: o["actor"] for o in subset}
        ack = {o["id"]: (o["actor"], {o["seq"]}) for o in subset if o["status"] == 200}
        exports = {a: data["reads"][via][a] for a in set(sent.values())}
        for a, rows in list(exports.items()):
            if not isinstance(rows, list):
                errors.append(f"{via} {a} unreadable: {rows}")
                del exports[a]
                sent = {i: actor for i, actor in sent.items() if actor != a}
                ack = {i: pair for i, pair in ack.items() if pair[0] != a}
        if via == "bucket1":
            # The witness may still be ahead of the bucket. Excuse only a
            # trailing backlog here, never a hole or a different assignment.
            present = {i for rows in exports.values() for _, i in rows}
            ack = {i: (a, seq) for i, (a, seq) in ack.items()
                   if not a.startswith("ledgerh/") or i in present or min(seq) <= len(exports[a])}
        _, problems = ledger_check.check(sent, ack, exports)
        errors.extend(f"{via}: {p}" for p in problems)
    if len(data["stops"]) != 3 or not all(s.endswith("exit 0") for s in data["stops"]) or data["verify"] != 0:
        errors.append("unclean stops or deep verification failed")
    return errors


def report(data):
    try:
        errors = judge(data)
    except (KeyError, IndexError, TypeError, ValueError, StopIteration) as error:
        print(f"FAIL: incomplete or invalid evidence ({error!r})")
        return 1
    for r in data["rounds"]:
        print(r["fault"], "sent", len(r["ops"]), "acked", sum(o["status"] == 200 for o in r["ops"]))
        if alarm := r.get("alarm"):
            polls = alarm["polls"]
            if len(polls) >= 2 and polls[-1][-1]:
                print("  alarm ms from due", polls[-2][0] - alarm["due"], "to", polls[-1][1] - alarm["due"],
                      "fired", data["reads"]["bucket2"][alarm["actor"]])
    ops = [o for r in data["rounds"] for o in r["ops"]]
    ids = {i for actor, rows in data["reads"]["bucket2"].items()
           if not actor.startswith("t/") and isinstance(rows, list) for _, i in rows}
    print("total sent", len(ops), "acked", sum(o["status"] == 200 for o in ops),
          "unacknowledged present", sum(o["status"] != 200 and o["id"] in ids for o in ops))
    for problem in errors[:30]:
        print(problem)
    print(f"FAIL ({len(errors)})" if errors else "PASS")
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(report(json.loads(pathlib.Path(sys.argv[1]).read_text())))
