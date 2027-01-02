#!/usr/bin/env python3
"""Compare local actor runtimes on a clean release. Smoke never records results."""
import argparse
import asyncio
from contextlib import ExitStack
import csv
from datetime import datetime, timezone
from itertools import groupby
import os
from pathlib import Path
import subprocess
import sys
import tomllib
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import measure_load
from measure_table import (CASES, FAILURES, FIELDS, HTTP, LIMITED, MACHINES, UNAVAILABLE,
                           enabled, limited, record, schedule, systems_for, table)
from measure_nodes import ROOT, SETTINGS, build, trial, versions


def execute(mode, case, refused, smoke=False, fixture=None):
    with trial(mode, case, smoke, fixture) as nodes:
        load = SETTINGS["smoke" if smoke else "load"][case]
        return measure_load.run(case, load, nodes, refused)


def check_disk(mode, smoke):
    with trial(mode, "hot", smoke) as check:
        check.check_disk()


def smoke_plan(product, systems, cases):
    selected = systems or [m for m in SETTINGS["modes"] if m.startswith((product or "wasmkeep") + "-")]
    return [(mode, case) for case in SETTINGS["smoke"] if not cases or case in cases
            for mode in systems_for(case) if mode in selected]


async def smoke_test(plan):
    from hot import local_bucket

    failed = False

    def check(mode, case, fixture=None):
        nonlocal failed
        if not enabled(mode):
            print(f"{mode} {case} {UNAVAILABLE}", flush=True)
            return
        try:
            execute(mode, case, [], True, fixture)
        except Exception as error:
            failed = True
            reason = str(error) if str(error) in FAILURES else type(error).__name__
            print(f"{mode} {case} failed ({reason})", flush=True)
        else:
            print(f"{mode} {case} passed", flush=True)

    for mode in dict.fromkeys(m for m, _ in plan if m.endswith("-local")):
        try:
            check_disk(mode, True)
            print(f"{mode} restart passed", flush=True)
        except Exception as error:
            failed = True
            reason = str(error) if str(error) in FAILURES else type(error).__name__
            print(f"{mode} restart failed ({reason})", flush=True)
    for case in dict.fromkeys(c for _, c in plan):
        if case in HTTP:
            measure_load.capacity(ROOT / "target/debug/ledgerload", SETTINGS["smoke"][case])
    for mode, case in plan:
        if mode.endswith("-local"):
            check(mode, case)
    bucket = [(m, c) for m, c in plan if not m.endswith("-local")]
    if not bucket:
        return failed
    async with local_bucket() as (env, _, port):
        endpoint = f"http://127.0.0.1:{port}"
        env["AWS_ENDPOINT"] = endpoint
        with urllib.request.urlopen(urllib.request.Request(f"{endpoint}/measure", method="PUT")):
            pass
        for mode, case in bucket:
            check(mode, case, env)
    return failed


def workspace_version():
    with (ROOT / "Cargo.toml").open("rb") as manifest:
        return tomllib.load(manifest)["workspace"]["package"]["version"]


def release():
    def git(*args):
        return subprocess.check_output(["git", "--no-optional-locks", *args], text=True).strip()
    commit = git("rev-parse", "HEAD")
    tags = git("tag", "--points-at", "HEAD").splitlines()
    clean = not git("status", "--porcelain", "--", ".", ":!bench/results")
    tag = "v" + workspace_version()
    if not clean or tag not in tags:
        raise SystemExit(f"Record only on the clean {tag} release commit")
    return commit


def collect(out, workload, pins, commit, machine, run, systems=None):
    writer = csv.DictWriter(out, FIELDS, lineterminator="\n")
    writer.writeheader()
    failed = False
    for (case, _), slots in groupby(schedule(workload, systems), lambda s: s[:2]):
        group = []
        speed = ""
        if case in HTTP:
            speed = str(measure_load.capacity(ROOT / "target/release/ledgerload", SETTINGS["load"][case]))
        for slot in slots:
            mode = slot[-1]
            row = record(workload, slot, pins, commit, machine, systems)
            row["client_rps"] = speed
            group.append(row)
            if not enabled(mode):
                row.update(status=UNAVAILABLE)
                continue
            refused = []
            try:
                result = run(mode, case, refused)
                row.update(status="ok", **{k: str(v) for k, v in result.items()})
            except Exception as error:
                failed = True
                # Never put paths, server responses or credentials in evidence.
                if isinstance(error, ValueError) and str(error) in FAILURES:
                    row.update(status=str(error))
                print(f'{case} {mode} {row["status"]}', file=sys.stderr)
            if case != "room":
                row["setup_refused"] = str(len(refused))
        if speed and limited(group):
            failed = True
            for row in group:
                if row["status"] == "ok":
                    row["status"] = LIMITED
        writer.writerows(group)
        out.flush()
    return failed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=[*CASES, "smoke", "table"])
    parser.add_argument("files", nargs="*", type=Path)
    parser.add_argument("--machine", choices=MACHINES)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--product", choices=["wasmkeep", "workerd", "celld", "rivet", "restate"])
    selection.add_argument("--system", action="append", choices=SETTINGS["modes"],
                           help="run only this system (repeatable)")
    parser.add_argument("--case", action="append", choices=SETTINGS["smoke"],
                        help="smoke only this case (repeatable)")
    args = parser.parse_args()
    if (args.product or args.case) and args.workload != "smoke":
        parser.error("--product and --case are for smoke only")
    if args.system and len(set(args.system)) != len(args.system):
        parser.error("repeated system")
    if args.workload == "table":
        if not args.files or args.system:
            parser.error("give the raw CSV files for one comparison")
        with ExitStack() as stack:
            text, failed = table(stack.enter_context(p.open(newline="")) for p in args.files)
        print(text)
        return failed
    if args.files:
        parser.error("only table reads files")
    os.chdir(ROOT)
    if args.workload == "smoke":
        plan = smoke_plan(args.product, args.system, args.case)
        if (not plan or set(args.system or []) - {m for m, _ in plan}
                or set(args.case or []) - {c for _, c in plan}):
            parser.error("no matching smoke trial for a selected system or case")
        build(True)
        versions(True, {m.split("-")[0] for m, _ in plan})
        return asyncio.run(smoke_test(plan))
    if not args.machine:
        parser.error("choose a machine class with --machine")
    modes = args.system or systems_for(args.workload)
    if not set(modes) <= set(systems_for(args.workload)):
        parser.error("system not available for this workload")
    products = {m.split("-")[0] for m in modes}
    commit = release()
    build(False)
    pins = versions(False, products)
    measure_load.require(pins["wasmkeep"] == workspace_version(), "wrong release binary")
    # The restart check is outside the timed trials. A failure applies to
    # every row of that mode and does not erase other products' evidence.
    disk = {}
    if args.workload != "failover":
        for mode in modes:
            if mode.endswith("-local"):
                try:
                    check_disk(mode, False)
                except Exception as error:
                    disk[mode] = str(error) if str(error) in FAILURES else "restart failed"

    def checked_run(mode, case, refused):
        if mode in disk:
            raise ValueError(disk[mode])
        return execute(mode, case, refused)

    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d-%H%M%S")
    path = ROOT / "bench/results" / f"{stamp}-{commit[:12]}-measure-{args.workload}.csv"
    partial = path.with_suffix(".csv.partial")
    with partial.open("x", newline="") as out:
        failed = collect(out, args.workload, pins, commit, args.machine, checked_run, args.system)
    measure_load.require(release() == commit and versions(False, products) == pins, "build changed")
    partial.rename(path)
    print(path.relative_to(ROOT))
    return failed


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, KeyError, ValueError, csv.Error, subprocess.CalledProcessError) as error:
        sys.exit(f"Comparison stopped ({type(error).__name__}). Check inputs and prerequisites.")
