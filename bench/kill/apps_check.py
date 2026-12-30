#!/usr/bin/env python3
"""Judges the cell of two apps that begin with this version, from its directory (PLAN.md).

    apps_check.py RUN_DIR --kills N --rate R --burst B [--cut N]

RUN_DIR holds what apps.sh leaves, and each node's events-[abc].jsonl. --rate and --burst
are the open app's limit on each node. --cut asks for at least N runs of a job whose first
delivery a kill cut, in the two apps together. Prints a line per gate, validity condition
and number, as check.py does. Exit 0: every gate passed and the cell is valid; 1: a gate
failed; 3: no gate failed, but the cell is void. Standard library only.
"""

import argparse
import collections
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check  # noqa: E402
from apps import ACTORS, APPS, JOBS, MODES, lines  # noqa: E402
from check import ledger_check, metric  # noqa: E402

AGAIN = 120  # seconds until an actor must acknowledge a write again
MINUTE = 60_000


def table(path):
    """The rows of a file, as words."""
    return [line.split() for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else None


def judge_writes(verdict, run):
    folders = {f"nodes {n}": run / "read/nodes" / n for n in "abc"} | {"bucket after the stop": run / "read/bucket"}
    files, sizes = {}, lines(run / "sizes.jsonl")
    for app, short in APPS.items():
        for mode, writes in MODES.items():
            class_ = f"{short}-{mode}"
            log = run / "logs" / f"{class_}.log"
            sent, acked, errors = ledger_check.read_logs([log])
            verdict.valid(f"{class_}, all written to", len(set(sent.values())) == ACTORS, f"{len(set(sent.values()))} of {ACTORS}")
            for name, folder in folders.items():
                summary, problems, silent = check.check_ids(folder, class_, sent, acked)
                verdict.gate(f"{class_} ({app}, {writes}), {name}", bool(acked) and not silent and not ledger_check.violations(summary, problems),
                             f"not readable: {', '.join(silent)}" if silent else
                             f"{summary['acknowledged']} acknowledged, {summary['acknowledged_missing']} missing, {summary['duplicates']} duplicates, "
                             f"{summary['acknowledged_wrong_seq']} with another number, {summary['present_never_sent']} never sent, {summary['sequence_holes']} holes")
                for problem in problems[:20]:
                    print(f"  PROBLEM {problem}")
            silence = check.longest_silence(log)
            away = {a: round(s) for a, s in silence.items() if s > AGAIN}
            verdict.gate(f"{class_}, every actor acknowledges again within {AGAIN} s", not away,
                         str(away) if away else f"the longest was {max(silence.values(), default=0):.0f} s")
            files |= {f["id"]: app for f in sizes if f["actor"].startswith(f"{class_}/") and f["id"] in acked}
            if app == "sealed":
                verdict.gate(f"{class_}, no request refused for the other app's flood", not errors.get("http-429"), f"{errors.get('http-429', 0)} answers 429")
            metric(f"apps/{class_}/acked", len(acked))
    read = {f["id"]: f for f in lines(run / "files.jsonl")}
    for app in APPS:
        mine = [i for i, a in files.items() if a == app]
        bad = [i for i in mine if not read.get(i, {}).get("whole")]
        verdict.gate(f"{app}, every file whole through a node", bool(mine) and not bad, f"{len(mine)} files of an acknowledged write, not whole: {bad[:9]}")
        metric(f"apps/{app}/files", len(mine))
        metric(f"apps/{app}/file_bytes", sum(read[i]["bytes"] for i in mine if i in read), "bytes")
    return collections.Counter(files.values())


def judge_sealed(verdict, run, files):
    scan = lines(run / "scan.jsonl")
    objects = [s for s in scan if "key" in s]
    clear = [s["key"] for s in objects if "sealed" in s["found"]]
    ended = any(s.get("last") for s in scan)
    verdict.gate("nothing of the encrypted app in the clear", not clear, f"{len(clear)} objects have its text: {clear[:5]}" if clear else f"{len(objects)} objects read, none has its text")
    held = [s for s in objects if s["key"].startswith(("state/kill/sealed/actors/", "state/kill/sealed/blobs/"))]
    bare = [s["key"] for s in held if not s["sealed"]]
    verdict.gate("all state and files of the encrypted app begin as sealed", bool(held) and not bare, f"{len(bare)} do not: {bare[:5]}" if bare else f"{len(held)} objects")
    # The same component wrote the same into the open app: there it has to be found.
    control = [s["key"] for s in objects if "open" in s["found"]]
    state = [k for k in control if {"wal", "snapshot"} & set(k.split("/"))]
    runs = [k for k in state if "o-runs" in k.split("/")]
    other = len([k for k in control if "blobs" in k.split("/")])
    verdict.valid("the scan finds what is in the clear", len(state) > len(runs) > 0 and other >= files["open"],
                  f"of the open app: {len(state) - len(runs)} objects of written state, {len(runs)} of runs, {other} files for {files['open']} files")
    verdict.valid("the scan ended with every object read", ended, f"{sum('round' in s for s in scan)} rounds, {sum('error' in s for s in scan)} broken off")
    for app in APPS:
        held = json.loads((run / f"files-{app}.json").read_text(encoding="utf-8"))
        want = held["files"] if app == "sealed" else 0
        verdict.gate(f"{app}, files that begin as sealed", held["marked_files"] == want and held["files"] >= files[app], f"{held['marked_files']} of {held['files']}")
    keyless = lines(run / "keyless.jsonl")
    verdict.gate("no state of the encrypted app without its key", bool(keyless) and all(k["exit"] not in (0, None) for k in keyless),
                 f"exit {[k['exit'] for k in keyless]}: {keyless[0]['said'][-160:] if keyless else ''}")


def judge_jobs(verdict, run, kills, cut_wanted):
    shown = json.loads((run / "jobs.json").read_text(encoding="utf-8"))
    cut = 0
    for app, short in APPS.items():
        folder, said = run / "read/bucket" / f"{short}-runs", {j.get("name"): j for j in shown.get(app, [])}
        twice, strange, unexplained, unreadable, failed = [], [], [], [], []
        planned = missed = told = again = 0
        for name in [*(f"each-{n:02}" for n in range(JOBS)), "hand"]:
            runs, deliveries, job = table(folder / f"{name}.runs"), table(folder / f"{name}.deliveries"), said.get(name, {})
            if not runs or deliveries is None or "missed" not in job:
                unreadable.append(name)
                continue
            many = collections.Counter(r[0] for r in deliveries)
            cut += sum(1 for r in runs if many[r[0]] > 1)
            told += len(deliveries)
            again += sum(n - 1 for n in many.values())
            strange += [f"{name}: {r}" for r in many if r not in {x[0] for x in runs}]
            if job.get("active") or (job.get("last") or {}).get("failed"):
                failed.append(name)
            by_hand = [r for r in runs if r[3] == "1"]
            if name == "hand":
                asked = [h for h in lines(run / "hand.jsonl") if h["app"] == app]
                taken = sum(h["accepted"] for h in asked)
                verdict.gate(f"{app}, a run asked for by hand runs once", taken <= len(by_hand) <= len(asked) and len(by_hand) == len(runs)
                             and all(h["duplicate"] for h in asked if h["accepted"]),
                             f"{len(asked)} asked for, {taken} accepted, {len(by_hand)} recorded, {sum(h['duplicate'] for h in asked)} said to be there already when asked for again")
                verdict.valid(f"{app}, runs by hand", 2 * taken >= len(asked) > 0, f"{taken} of {len(asked)} accepted")
                continue
            dates = collections.Counter(int(r[2]) for r in runs)
            twice += [f"{name}: {d}" for d, n in dates.items() if n > 1]
            strange += [f"{name}: {r}" for r in runs if r[1] != name or int(r[2]) % MINUTE or r[3] != "0"]
            planned += len(dates)
            holes = [d for d in range(min(dates), max(dates), MINUTE) if d not in dates]
            missed += len(holes)
            if len(holes) > job["missed"]:
                unexplained.append(f"{name}: {len(holes)} dates without a run, {job['missed']} counted by the scheduler")
            unexplained += [f"{name}: {d}" for d in holes if not any(d - 90_000 < k < d + 150_000 for k in kills)]
        verdict.gate(f"{app}, every job readable", not unreadable, str(unreadable) if unreadable else f"{JOBS + 1} jobs and their records")
        verdict.gate(f"{app}, each planned date has one run at most", not twice, str(twice[:5]) if twice else f"{planned} runs of {JOBS} jobs, each with a date and an id of its own")
        verdict.gate(f"{app}, every run that began is recorded, of its own job", not strange, str(strange[:5]) if strange else f"{told} deliveries, {again} of them again after a cut one")
        verdict.gate(f"{app}, a date without a run is one that a kill cost, and is counted", not unexplained, str(unexplained[:5]) if unexplained else f"{missed} dates")
        verdict.gate(f"{app}, no job failed or still runs", not failed, str(failed) if failed else "none")
        verdict.valid(f"{app}, jobs ran", planned >= JOBS * 3, f"{planned} runs")
        metric(f"apps/{app}/job_runs", planned)
        metric(f"apps/{app}/job_deliveries", told)
        metric(f"apps/{app}/job_dates_missed", missed)
    verdict.valid("runs that a kill cut", cut >= cut_wanted, f"{cut} delivered more than once, {cut_wanted} wanted")


def judge_limits(verdict, run, rate, burst):
    floods = lines(run / "flood.jsonl")
    over, let, held = [], 0, 0
    for f in floods:
        through = sum(n for status, n in f["told"].items() if status not in ("429", "None"))
        let, held = let + through, held + f["told"].get("429", 0)
        # What it earned meanwhile, on top of a full bucket; one second for the edges.
        if through > burst + rate * (f["seconds"] + 1):
            over.append([f["node"], through, f["seconds"]])
    verdict.gate("no node lets more through than the app's limit", not over, f"node, requests, seconds: {over}" if over else f"{len(floods)} floods: {let} let through, {held} refused with 429")
    verdict.valid("floods over the limit", bool(floods) and all(f["told"].get("429", 0) > 0 for f in floods), f"{len(floods)}")
    metric("apps/flood_let_through", let)
    metric("apps/flood_refused", held)


def judge(run, wanted, rate, burst, cut):
    verdict = check.Verdict()
    events = {n: lines(run / f"events-{n}.jsonl") for n in "abc"}
    kills = [e["at_ms"] for es in events.values() for e in es if e["event"] == "kill"]
    dead = sum(1 for es in events.values() for e in es if e["event"] == "exit" and e["code"] == -9)
    unasked = [(n, e) for n, es in events.items() for e in es if e["event"] == "exit-unasked"]
    verdict.gate("no node stopped by itself", not unasked, str(unasked[:3]) if unasked else "none")
    verdict.valid("kills", len(kills) == dead == wanted, f"{len(kills)} sent, {dead} ended by SIGKILL, {wanted} wanted")
    verdict.valid("run not cut short", not (run / "stopped").exists(), (run / "stopped").read_text(encoding="utf-8").strip() if (run / "stopped").exists() else "whole")
    files = judge_writes(verdict, run)
    judge_sealed(verdict, run, files)
    judge_jobs(verdict, run, kills, cut)
    judge_limits(verdict, run, rate, burst)
    check.judge_rule(verdict, run, apps=[f"kill/{app}" for app in APPS])
    for app in APPS:
        said = (run / f"verify-{app}.log").read_text(encoding="utf-8").rstrip()
        verdict.gate(f"{app}, cluster verify --deep", said.endswith("verify-exit=0"), said.splitlines()[-1])
    return verdict


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--kills", type=int, required=True)
    parser.add_argument("--rate", type=float, required=True)
    parser.add_argument("--burst", type=float, required=True)
    parser.add_argument("--cut", type=int, default=0)
    args = parser.parse_args()
    verdict = judge(args.run, args.kills, args.rate, args.burst, args.cut)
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
