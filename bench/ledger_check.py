#!/usr/bin/env python3
"""Check ledger exports against the generators' logs (bench/ledger/README.md).

    ledger_check.py --log gen0.log [--log gen1.log ...] --exports DIR

DIR holds one ACTOR.txt per actor (`ledgerload export`): `seq id` lines.
Each log line is `sent TIME ACTOR ID`, `ack TIME ACTOR ID SEQ` or
`err TIME ACTOR ID REASON`. Per actor, it checks that:

  * every acknowledged id is in the export exactly once, and the number it
    was acknowledged with is the one the export holds;
  * no id is in the export that no generator sent (or that was sent for
    another actor);
  * no id is in the export twice, and no number twice;
  * the numbers run 1, 2, 3 ... with no hole.

An id sent and never acknowledged may be in the export or not; both are
counted. Exit status is 0 when every count that must be zero is zero.
Standard library only.
"""

import argparse
import os
import sys


class Bad(Exception):
    pass


def read_logs(paths):
    """Returns (sent, acked, errors): sent maps id to actor, acked maps id
    to (actor, seq set), errors counts `err` lines (retries) by reason."""
    sent, acked, errors = {}, {}, {}
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                words = line.split()
                if not words:
                    continue
                where = f"{path}:{number}"
                kind = words[0]
                if kind == "sent" and len(words) == 4:
                    _, _, actor, op = words
                    if sent.setdefault(op, actor) != actor:
                        raise Bad(f"{where}: id {op} sent for two actors")
                elif kind == "ack" and len(words) == 5:
                    _, _, actor, op, seq = words
                    if not seq.isdigit():
                        raise Bad(f"{where}: bad sequence number {seq!r}")
                    entry = acked.setdefault(op, (actor, set()))
                    if entry[0] != actor:
                        raise Bad(f"{where}: id {op} acknowledged for two actors")
                    entry[1].add(int(seq))
                elif kind == "err" and len(words) >= 5:
                    errors[words[4]] = errors.get(words[4], 0) + 1
                else:
                    raise Bad(f"{where}: unrecognized line {line.strip()!r}")
    return sent, acked, errors


def read_export(path):
    """Returns [(seq, id)] in file order."""
    rows = []
    with open(path, encoding="utf-8") as handle:
        for number, line in enumerate(handle, 1):
            words = line.split()
            if not words:
                continue
            if len(words) != 2 or not words[0].isdigit():
                raise Bad(f"{path}:{number}: expected `seq id`, got {line.strip()!r}")
            rows.append((int(words[0]), words[1]))
    return rows


def check(sent, acked, exports):
    """exports maps actor to [(seq, id)]. Returns (summary dict, problems)."""
    summary = {
        "actors": len(exports),
        "sent": len(sent),
        "acknowledged": len(acked),
        "acknowledged_found": 0,
        "acknowledged_missing": 0,
        "acknowledged_wrong_seq": 0,
        "present_never_sent": 0,
        "duplicates": 0,
        "sequence_holes": 0,
        "unacknowledged": 0,
        "unacknowledged_present": 0,
        "unacknowledged_absent": 0,
    }
    problems = []
    # An id acknowledged but never logged as sent is a log fault.
    for op, (actor, _) in acked.items():
        if op not in sent:
            problems.append(f"acknowledged id {op} ({actor}) was never logged as sent")
    actors = set(exports) | set(sent.values())
    for actor in sorted(actors):
        rows = exports.get(actor)
        if rows is None:
            # No export for an actor that sent: every acknowledged id is lost.
            rows = []
            problems.append(f"{actor}: no export")
        by_id, by_seq = {}, {}
        for seq, op in rows:
            by_id.setdefault(op, []).append(seq)
            by_seq.setdefault(seq, []).append(op)
        for op, seqs in sorted(by_id.items()):
            if len(seqs) > 1:
                summary["duplicates"] += 1
                problems.append(f"{actor}: id {op} present {len(seqs)} times (seq {seqs})")
            if sent.get(op) != actor:
                summary["present_never_sent"] += 1
                problems.append(f"{actor}: id {op} present but never sent to this actor")
        for seq, ops in sorted(by_seq.items()):
            if len(ops) > 1:
                summary["duplicates"] += 1
                problems.append(f"{actor}: seq {seq} held by {len(ops)} ids {ops}")
        # Holes: the numbers must be exactly 1..n.
        if by_seq:
            top = max(by_seq)
            holes = [n for n in range(1, top + 1) if n not in by_seq]
            odd = [n for n in by_seq if n < 1]
            if holes or odd:
                summary["sequence_holes"] += len(holes) + len(odd)
                shown = (holes + odd)[:10]
                problems.append(f"{actor}: sequence holes at {shown}{' ...' if len(holes) + len(odd) > 10 else ''}")
        for op, owner in sent.items():
            if owner != actor:
                continue
            present = op in by_id
            if op in acked:
                if present:
                    summary["acknowledged_found"] += 1
                    if acked[op][1] != {by_id[op][0]} and len(by_id[op]) == 1:
                        summary["acknowledged_wrong_seq"] += 1
                        problems.append(
                            f"{actor}: id {op} acknowledged as seq {sorted(acked[op][1])} "
                            f"but exported as {by_id[op][0]}")
                else:
                    summary["acknowledged_missing"] += 1
                    problems.append(f"{actor}: acknowledged id {op} is missing")
            else:
                summary["unacknowledged"] += 1
                key = "unacknowledged_present" if present else "unacknowledged_absent"
                summary[key] += 1
    return summary, problems


def violations(summary, problems):
    keys = ("acknowledged_missing", "acknowledged_wrong_seq", "present_never_sent",
            "duplicates", "sequence_holes")
    return any(summary[k] for k in keys) or bool(problems)


def report(summary, errors, problems):
    lines = [
        f"actors:                              {summary['actors']}",
        f"ids sent:                            {summary['sent']}",
        f"acknowledged:                        {summary['acknowledged']}",
        f"  acknowledged and found:            {summary['acknowledged_found']}",
        f"  acknowledged and missing (0):      {summary['acknowledged_missing']}",
        f"  acknowledged, other seq (0):       {summary['acknowledged_wrong_seq']}",
        f"present but never sent (0):          {summary['present_never_sent']}",
        f"duplicates (0):                      {summary['duplicates']}",
        f"sequence holes (0):                  {summary['sequence_holes']}",
        f"sent, not acknowledged:              {summary['unacknowledged']}",
        f"  present:                           {summary['unacknowledged_present']}",
        f"  absent:                            {summary['unacknowledged_absent']}",
        "attempts that failed (retried):      "
        + (", ".join(f"{r} x{n}" for r, n in sorted(errors.items())) or "none"),
    ]
    for problem in problems[:50]:
        lines.append(f"PROBLEM {problem}")
    if len(problems) > 50:
        lines.append(f"... and {len(problems) - 50} more")
    lines.append("FAIL" if violations(summary, problems) else "PASS")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--log", action="append", required=True, help="a generator's log; repeat for each")
    parser.add_argument("--exports", required=True, help="directory of ACTOR.txt exports")
    args = parser.parse_args(argv)
    try:
        sent, acked, errors = read_logs(args.log)
        exports = {}
        for name in sorted(os.listdir(args.exports)):
            if name.endswith(".txt"):
                exports[name[:-4]] = read_export(os.path.join(args.exports, name))
    except (Bad, OSError) as error:
        print(f"ledger_check: {error}", file=sys.stderr)
        return 2
    summary, problems = check(sent, acked, exports)
    print(report(summary, errors, problems))
    return 1 if violations(summary, problems) else 0


if __name__ == "__main__":
    sys.exit(main())
