"""Plan the warm ledger test on a real bucket. No bucket access without --execute."""
import argparse
import asyncio
import csv
import itertools
import os
from pathlib import Path
import re
import secrets
import tempfile

from hot import MODES, trial


def estimate(path):
    # One set of 54 runs per added delay. Keep the same 54 on real storage,
    # with the provider's own latency. Include startup and shutdown.
    totals = {}
    with path.open() as src:
        for row in csv.DictReader(src):
            if row["disturbed"] == "0" and float(row["seconds"]) >= 60:
                key = (row["repeat"], row["writers"], row["half_reads"], row["mode"])
                totals.setdefault(row["delay_ms"], {})[key] = int(row["including_setup"])
    if set(totals) != {"0", "20", "200"} or any(len(rows) != 54 for rows in totals.values()):
        raise ValueError("need a complete local matrix for the cost estimate")
    costs = [sum(rows.values()) for rows in totals.values()]
    return min(costs), max(costs)


async def plan(args):
    bucket = os.environ["WASMKEEP_COMPARE_BUCKET"]
    if not re.fullmatch(r"s3://[a-z0-9][a-z0-9.-]+", bucket):
        raise ValueError("WASMKEEP_COMPARE_BUCKET must be s3://BUCKET without a path")
    if not re.fullmatch(r"[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*", args.prefix):
        raise ValueError("use a nonempty prefix of names made of letters, digits, _ and -")
    base = f"{bucket}/{args.prefix}/{secrets.token_hex(8)}"
    low, high = estimate(args.local)
    print(f"Would use 54 fresh prefixes under {base}/, one per trial.")
    print("Each holds one node's leases and metadata, ledger/a0, its segments and snapshots.")
    print("No new bucket. Objects remain after shutdown. No cleanup of the prefixes.")
    print(f"Local reference range including setup and shutdown: {low:,} to {high:,} requests.")
    print("Estimate only. Latency, retries, pagination and background work change the bill.")
    if not args.execute:
        return
    if not args.output:
        raise ValueError("supply a new --output file")
    env = {k: v for k, v in os.environ.items() if k == "PATH" or k.startswith("AWS_")}
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"):
        if not env.get(key):
            raise ValueError(f"missing {key}")
    cells = itertools.product(range(1, 4), [10, 4, 1], [0, 1], MODES)
    with args.output.open("x") as out:
        for repeat, writers, half, mode in cells:
            suffix = f"{repeat}-{writers}-{half}-{mode}"
            print(suffix, flush=True)
            with tempfile.TemporaryDirectory() as tmp:
                data = await trial(Path(tmp), f"{base}/{suffix}", env, 0, writers, half, mode, 60, None)
            row = dict(repeat=repeat, delay_ms="real", writers=writers, half_reads=half, mode=mode, **data)
            writer = csv.DictWriter(out, list(row), lineterminator="\n")
            if not out.tell():
                writer.writeheader()
            writer.writerow(row)
            out.flush()
            if row["disturbed"]:
                raise RuntimeError("disturbed trial, stopping to avoid unplanned requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix")
    parser.add_argument("--local", type=Path, required=True, help="local runs.csv for the estimate")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--execute", action="store_true", help="write to the bucket and incur costs")
    asyncio.run(plan(parser.parse_args()))
