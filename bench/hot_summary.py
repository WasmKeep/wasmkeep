"""Validate the full local matrix and summarize three independent repeats."""
import csv
import itertools
import statistics
import sys
from pathlib import Path

from hot import MODES

KEY = ["delay_ms", "writers", "half_reads", "mode"]
MEASURES = ["ids_s", "mean_batch", "puts_id", "queue_p50_ms", "queue_p99_ms",
            "write_p50_ms", "write_p99_ms", "read_p50_ms", "read_p99_ms",
            "timeouts", "failures", "requests"]


def summarize(rows):
    cells = {key: {} for key in itertools.product(["0", "20", "200"], ["1", "4", "10"], ["0", "1"], MODES)}
    for row in rows:
        key = tuple(row[k] for k in KEY)
        cell = cells[key]
        n = int(row["confirmed"])
        sizes = [int(row[f"b{i}"]) for i in range(1, 11)]
        seconds = float(row["seconds"])
        if (seconds < 60 or not n or int(row["failures"]) or int(row["reads"]) != n * int(key[2])
                or n != sum(i * count for i, count in enumerate(sizes, 1))
                or abs(float(row["ids_s"]) - n / seconds) > .0001
                or abs(float(row["mean_batch"]) - n / sum(sizes)) > .00001
                or abs(float(row["puts_id"]) - int(row["puts"]) / n) > .000001
                or int(row["puts"]) < sum(sizes)
                or (key[3] == "single" and sizes[0] != n)
                or (key[3] == "prefilled" and sizes[-1] * 10 != n)
                or (key[3] == "queued" and any(sizes[int(key[1]):]))):
            raise ValueError(f"inconsistent counts for {key}")
        if row["disturbed"] == "1":
            continue
        if row["repeat"] in cell:
            raise ValueError(f"duplicate repeat for {key}")
        cell[row["repeat"]] = row
    result = []
    for key, cell in cells.items():
        if set(cell) != {"1", "2", "3"}:
            raise ValueError(f"missing repeat for {key}")
        row = dict(zip(KEY, key))
        for m in MEASURES:
            values = [float(r[m]) for r in cell.values() if r[m]]
            if len(values) != (0 if key[2] == "0" and m.startswith("read_") else 3):
                raise ValueError(f"missing {m} for {key}")
            for suffix, fn in [("", statistics.median), ("_min", min), ("_max", max)]:
                row[m + suffix] = fn(values) if values else ""
        result.append(row)
    return result


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    with (folder / "runs.csv").open() as src:
        rows = summarize(csv.DictReader(src))
    with (folder / "summary.csv").open("w") as out:
        writer = csv.DictWriter(out, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
