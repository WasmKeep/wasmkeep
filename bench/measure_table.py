"""Strict CSV contract. Do not salvage a median from the passing rounds."""
from collections import defaultdict
import csv
from itertools import groupby
import json
import math
import re
from statistics import median

from measure_load import require
from measure_nodes import SETTINGS

CASES = {"counter": ["hot", "many"], "room": ["room"], "wake": ["wake"],
         "failover": ["failover"]}
METRICS = {"hot": "Hot counter", "many": "Many counters",
           "room": "Room, worst time to last socket", "wake": "Wake, first read",
           "failover": "Kill to last recovered actor"}
FIELDS = ("workload", "case", "round", "position", "mode", "version", "commit", "machine",
          "settings", "saved", "status", "ns", "rps", "p50_ns", "p99_ns", "client_rps", "setup_refused")
MACHINES = ("dedicated-disk", "dedicated-tmpfs", "vm-disk", "vm-tmpfs")
FAILURES = ("failed", "restart failed", "server exited", "server unavailable", "application exited",
            "request failed", "storage unavailable", "applications unavailable", "wrong owner",
            "lost acknowledged write", "actor still warm", "invalid ledger",
            "missing or duplicate delivery", "takeover timed out", "wrong stored messages")
UNAVAILABLE = "not measured by us"
LIMITED = "limited by the client"
HTTP = ("hot", "many", "wake")


def by_round(rows):
    return groupby(rows, lambda r: (r["case"], r["round"]))


def limited(group):
    fastest = max((float(r["rps"]) for r in group if r["rps"]), default=0)
    return float(group[0]["client_rps"]) < 3 * fastest


def enabled(mode):
    return mode not in SETTINGS.get("unmeasured", [])


def schedule(workload):
    rounds = SETTINGS["rounds"]
    require(rounds >= 5, "too few rounds")
    modes = SETTINGS["cluster" if workload == "failover" else "single"]
    for r in range(rounds):
        for case in CASES[workload]:
            live = [m for m in modes if enabled(m)]
            skipped = [m for m in modes if m not in live]
            offset = r % len(live)
            order = live[offset:] + live[:offset]
            for pos, mode in enumerate(order + skipped, 1):
                yield case, r + 1, pos, mode


def record(workload, slot, versions, commit, machine):
    case, repeat, position, mode = slot
    settings = dict(SETTINGS["load"][case], profile=SETTINGS["profiles"][mode],
                    nodes=3 if case == "failover" else 1)
    if case == "wake":
        settings["idle_options"] = SETTINGS["wake_options"][mode.split("-")[0]]
    return dict(workload=workload, case=case, round=str(repeat), position=str(position),
                mode=mode, version=versions[mode.split("-")[0]], commit=commit, machine=machine,
                settings=json.dumps(settings, sort_keys=True, separators=(",", ":")),
                saved=SETTINGS["modes"][mode], status="failed", ns="", rps="", p50_ns="", p99_ns="", client_rps="",
                setup_refused="")


def parse(stream):
    reader = csv.DictReader(stream, strict=True)
    require(reader.fieldnames == list(FIELDS), "wrong columns")
    rows = list(reader)
    require(rows and all(set(row) == set(FIELDS) and None not in row.values() for row in rows),
            "empty or malformed CSV")
    first = rows[0]
    workload, commit, machine = first["workload"], first["commit"], first["machine"]
    require(workload in CASES and machine in MACHINES and re.fullmatch("[a-f0-9]{40}", commit),
            "bad run metadata")
    versions = {}
    for row, slot in zip(rows, schedule(workload), strict=True):
        case, _, _, mode = slot
        product = mode.split("-")[0]
        version = row["version"]
        require(re.fullmatch(r"\d+\.\d+\.\d+", version), "bad version")
        versions.setdefault(product, version)
        expected = record(workload, slot, versions, commit, machine)
        status = row["status"]
        measured = status in ("ok", LIMITED)
        keys = set()
        if case in HTTP:
            keys.add("client_rps")
            if measured:
                keys.update(("rps", "p50_ns", "p99_ns"))
                require(float(row["p50_ns"]) <= float(row["p99_ns"]), "invalid percentiles")
        elif measured:
            require(status == "ok")
            keys.add("ns")
        for key in keys:
            require(math.isfinite(float(row[key])) and float(row[key]) > 0, "invalid timing")
            expected[key] = row[key]
        if enabled(mode) and case != "room":
            require(row["setup_refused"].isdecimal(), "refused writes not counted")
            expected["setup_refused"] = row["setup_refused"]
        expected["status"] = status
        require(row == expected, "mixed metadata or wrong order")
        if not enabled(mode):
            require(status == UNAVAILABLE, "wrong capability")
        else:
            require(measured or status in FAILURES, "invalid failure")
    for (case, _), batch in by_round(rows):
        if case in HTTP:
            group = list(batch)
            require(len({r["client_rps"] for r in group}) == 1, "mixed calibration")
            expected = LIMITED if limited(group) else "ok"
            require(all(r["status"] == expected for r in group if r["rps"]), "wrong client limit")
    return rows, (commit, machine, versions)


def table(streams):
    groups = defaultdict(list)
    seen = set()
    metadata = None
    for stream in streams:
        rows, meta = parse(stream)
        workload = rows[0]["workload"]
        require(workload not in seen and (not metadata or metadata == meta), "mixed or repeated suite")
        metadata = meta
        seen.add(workload)
        for row in rows:
            groups[row["case"], row["mode"]].append(row)
    require(metadata, "no runs")
    commit, machine, _ = metadata
    lines = [f"Commit `{commit}` on {machine}. Median [min, max] over {SETTINGS['rounds']} runs.", "",
             "| Workload | Mode | Version | What is saved | Requests/s | p50 ms | p99 ms | Time ms | First writes refused | Check |",
             "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    failed = False
    for (case, mode), group in groups.items():
        row = group[0]
        errors = {r["status"] for r in group} - {"ok"}
        if errors:
            failed |= errors != {UNAVAILABLE}
        check = " / ".join(sorted(errors)) or (
            "No acknowledged write lost or repeated" if case == "failover" else "Passed")
        cells = [METRICS[case], mode, row["version"], row["saved"]]
        for key in ("rps", "p50_ns", "p99_ns", "ns"):
            if errors or not row[key]:
                cells.append("—")
                continue
            scale = 1 if key == "rps" else 1e6
            values = [float(r[key]) / scale for r in group]
            cells.append(f"{median(values):.6g} [{min(values):.6g}, {max(values):.6g}]")
        refused = [int(r["setup_refused"]) for r in group if r["setup_refused"]]
        cells.append(str(sum(refused)) if refused else "—")
        lines.append("| " + " | ".join([*cells, check]) + " |")
    return "\n".join(lines), failed
