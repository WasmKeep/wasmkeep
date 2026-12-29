"""Run one local pair at a time. Keep noisy samples and repeat them."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import time

MODES = ("solo", "one", "default", "budget", "both", "solo_capped", "wide")
SOLO = ("solo", "solo_capped")
SLOTS = ("default", "slots")
HEADER = ("round,load_max,status,mode,workers,a_ok,a_quota,a_errors,a_sql_ms,b_requests,"
          "b_p50_us,b_p99_us,b_ack,b_restored,b_lost,b_errors,b_quota,lease_delay_ms")
CARGO = ["cargo", "--offline", "nextest"]


def sample(metadata, mode):
    command = CARGO + ["run", "--binaries-metadata", metadata, "--run-ignored", "only",
                       "--no-capture", "paired_sql_workload"]
    load = os.getloadavg()[0]
    with tempfile.TemporaryFile(mode="w+") as log:
        with subprocess.Popen(command, env=dict(os.environ, WK_PAIR=mode),
                              stdout=log, stderr=subprocess.STDOUT) as proc:
            while proc.poll() is None:
                time.sleep(0.25)
                load = max(load, os.getloadavg()[0])
        log.seek(0)
        output = log.read()
    rows = [line.split("PAIR ", 1)[1] for line in output.splitlines() if "PAIR " in line]
    if len(rows) != 1 or not rows[0].startswith(mode + ","):
        raise SystemExit(output)
    return load, rows[0], output if proc.returncode else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--modes", nargs="+", choices=MODES + ("slots",), default=MODES)
    args = parser.parse_args()
    if args.rounds < 1 or tuple(args.modes) not in (MODES, SOLO, SLOTS):
        parser.error("Use complete rounds, --modes solo solo_capped or --modes default slots")
    if not 1 <= args.seconds <= 60:
        parser.error("Use a sample length between 1 and 60 seconds")
    os.environ["WK_PAIR_SECONDS"] = str(args.seconds)
    os.environ["CARGO_NET_OFFLINE"] = "true"
    with tempfile.TemporaryDirectory() as tmp, args.results.open("x") as results:
        metadata = Path(tmp) / "binaries.json"
        with metadata.open("w") as out:
            subprocess.run(CARGO + ["list", "--locked", "-p", "wasmkeep-server",
                                     "--test", "cluster_over_tls", "--list-type",
                                     "binaries-only", "--message-format", "json"],
                           stdout=out, check=True)
        print(HEADER, file=results, flush=True)
        for number in range(1, args.rounds + 1):
            modes = args.modes if number % 2 else reversed(args.modes)
            for mode in modes:
                while True:
                    while os.getloadavg()[0] > 12:
                        time.sleep(5)
                    load, row, error = sample(metadata, mode)
                    status = "disturbed" if load > 12 else "ok"
                    if error:
                        status = "failed"
                    line = f"{number},{load:.2f},{status},{row}"
                    print(line, file=results, flush=True)
                    print(line, flush=True)
                    if error:
                        raise SystemExit(error)
                    if status == "ok":
                        break


if __name__ == "__main__":
    main()
