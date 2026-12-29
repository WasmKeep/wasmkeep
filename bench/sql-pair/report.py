"""Summarize complete rounds of the paired SQL workload."""
import csv
from statistics import median
import sys

from run import MODES, SOLO, SLOTS

with open(sys.argv[1], newline="") as source:
    rows = list(csv.DictReader(source))

valid = {}
disturbed = set()
for row in rows:
    key = (int(row["round"]), row["mode"])
    if row["status"] == "disturbed":
        print("Excluded", key, "at load", row["load_max"])
        disturbed.add(key)
        continue
    if row["status"] != "ok" or float(row["load_max"]) > 12 or key in valid:
        raise SystemExit(f"Bad sample {key}")
    valid[key] = row

if not valid or disturbed.difference(valid):
    raise SystemExit("Missing clean samples")
rounds = range(1, 1 + max(r for r, mode in valid))
found = {m for r, m in valid}
modes = next((case for case in (SOLO, SLOTS) if found == set(case)), MODES)
if set(valid) != {(r, m) for r in rounds for m in modes}:
    raise SystemExit("Incomplete rounds")
if len({row["b_requests"] for row in valid.values()}) != 1:
    raise SystemExit("Samples have different lengths")
for key, row in valid.items():
    if any(int(row[c]) for c in ("a_errors", "b_lost", "b_errors", "b_quota")):
        raise SystemExit(f"Errors or lost writes in {key}")
    if row["b_ack"] != row["b_restored"] or int(row["b_ack"]) * 4 != int(row["b_requests"]):
        raise SystemExit(f"Write mismatch in {key}")


def values(mode, column):
    return [int(valid[r, mode][column]) for r in rounds]


def typical(mode, column="b_p99_us"):
    return median(values(mode, column))


print("mode   B p50 us   B p99 us (range)   A SQL ms   A ok   A quota   worst lease delay ms")
for mode in modes:
    p99 = values(mode, "b_p99_us")
    print(mode, typical(mode, "b_p50_us"), typical(mode), (min(p99), max(p99)),
          typical(mode, "a_sql_ms"), typical(mode, "a_ok"), typical(mode, "a_quota"),
          max(values(mode, "lease_delay_ms")))
print("Restored acknowledgements", sum(int(row["b_ack"]) for row in valid.values()))
pairs = [("default", "budget"), ("budget", "both"), SOLO] if modes == MODES else [modes]
for a, b in pairs:
    wins = sum(x < y for x, y in zip(values(b, "b_p99_us"), values(a, "b_p99_us")))
    print(f"{a} to {b}: p99 {(typical(b) / typical(a) - 1):+.1%}, lower in {wins}/{len(rounds)}")
if modes == MODES:
    for mode in ("budget", "both"):
        print(mode, "p99 below default and twice solo:",
              typical(mode) < min(typical("default"), 2 * typical("solo")))
if "solo" in modes:
    print("Solo p99 within 5% overhead:", typical("solo_capped") <= 1.05 * typical("solo"))
