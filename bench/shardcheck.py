#!/usr/bin/env python3
"""Check the sharded key-value example against shardload's logs
(bench/shardload/README.md).

    shardcheck.py --log run.ndjson [--log ...] --target http://HOST:PORT
                  [--target ...] [--path actor/app] [--json report.json]

Reads the logs (`shardload run`), then through **every** target lists the
keys (`GET PATH/ACTORi/kv?prefix=P`, page after page) and reads each key
logged (`GET PATH/ACTORi/kv/KEY`), the app actor `ACTORi` its own for each
target. It fails when:

  * a key is listed twice by one node (doubled), a listed key was never
    sent (unknown), or an acknowledged key is missing from a listing;
  * the nodes' listings differ;
  * an acknowledged key reads `404` (lost), cannot be read (unreadable),
    holds a value never sent for it (foreign), or a value sent before its
    last acknowledged one (stale: an acknowledged write lost);
  * a key reads differently through two nodes;
  * a key's acknowledged versions do not grow with its writes (ADR 0049,
    section 8: a version is never reused across a move);
  * two shards answered for one key under one map version (two_shards),
    or a key was answered under a lower map version after it had been
    answered under a higher one (shard_regressions: an old owner still
    serving after the move). Read from the `shard` and `map` fields
    shardload logs on `ack` and `read` lines when the app names, in its
    `x-shard` and `x-shard-map` headers, the shard that answered and the
    map version under which that shard served the key (its own, not the
    caller's snapshot). A key's operations come from one generator, one at
    a time, so its lines are in order. Lines without the fields are not
    judged; the report's `shard_answers` says how many were, and
    `two_shards_checked` is false when there were none. With
    `--require-shards` that fails the check, so a gate cannot pass
    without it.

A key never acknowledged may be absent or hold any value sent for it. Each
key must be written by one generator (`--gen`); writes of a key are ordered
by their number. It also reports the longest stretch of failed attempts for
one write (from its first failure to its acknowledgement) with their
reasons: `http-503` refusals are the closed window as the writers saw it,
connection errors and timeouts a node down. Exit status 0 when every count
that must be zero is zero. Standard library only.
"""

import argparse
import concurrent.futures
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

MUST_BE_ZERO = (
    "doubled",
    "unknown",
    "missing",
    "listings_differ",
    "lost",
    "unreadable",
    "foreign",
    "stale",
    "differ",
    "version_regressions",
    "two_generators",
    "two_shards",
    "shard_regressions",
    "shards_not_checked",
)


class Bad(Exception):
    pass


def read_logs(paths):
    """Returns (keys, prefixes): keys maps a key to its record, with `sent`
    (n -> value, time), `acks` (n -> version, time), `errs` (n -> list of
    (time, reason)) and `gen`."""
    keys, prefixes = {}, set()
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                line = line.strip()
                if not line:
                    continue
                where = f"{path}:{number}"
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise Bad(f"{where}: not JSON: {error}") from None
                kind = event.get("t")
                if kind == "start":
                    prefixes.add(event["key_prefix"])
                    continue
                if kind not in ("sent", "ack", "err"):
                    continue
                key, n, value = event["key"], event["n"], event["value"]
                record = keys.setdefault(
                    key, {"sent": {}, "acks": {}, "errs": {}, "gens": set()}
                )
                if kind == "sent":
                    if n in record["sent"] and record["sent"][n][0] != value:
                        raise Bad(f"{where}: write {n} of {key} sent twice")
                    record["sent"][n] = (value, event["time"])
                    record["gens"].add(value.rsplit(f"-{key}-", 1)[0])
                elif kind == "ack":
                    record["acks"][n] = (event.get("version"), event["time"])
                else:
                    record["errs"].setdefault(n, []).append(
                        (event["time"], event["reason"])
                    )
    for key, record in keys.items():
        for n in record["acks"]:
            if n not in record["sent"]:
                raise Bad(f"{key}: write {n} acknowledged, never sent")
    return keys, prefixes


def read_shard_answers(paths):
    """Returns {key: [(time, map version, shard), ...]} in log order, from
    the `ack` and `read` lines that carry both `shard` and `map`."""
    answers = {}
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise Bad(f"{path}:{number}: not JSON: {error}") from None
                if event.get("t") not in ("ack", "read"):
                    continue
                shard, version = event.get("shard"), event.get("map")
                if shard is None or version is None:
                    continue
                answers.setdefault(event["key"], []).append(
                    (event.get("time", 0.0), version, shard))
    return answers


def judge(keys, listings, values, shard_answers=None, require_shards=False):
    """Judges what the nodes answered. `listings` maps a target to its list
    of keys (in the order listed); `values` maps a target to {key: (status,
    body)}, status None when the key could not be read; `shard_answers` is
    `read_shard_answers`'s. Returns the report."""
    counts = {name: 0 for name in MUST_BE_ZERO}
    counts.update(acked_keys=0, unacked_keys=0, unacked_present=0, writes=0, acked=0)
    problems = []

    def bad(kind, text):
        counts[kind] += 1
        if len(problems) < 200:
            problems.append(f"{kind}: {text}")

    shard_answers = shard_answers or {}
    counts["shard_answers"] = sum(len(seen) for seen in shard_answers.values())
    if require_shards and not counts["shard_answers"]:
        bad("shards_not_checked", "no ack or read line names the shard that answered")
    for key, seen in sorted(shard_answers.items()):
        by_version = {}
        for _, version, shard in seen:
            by_version.setdefault(version, set()).add(shard)
        for version, shards in sorted(by_version.items()):
            if len(shards) > 1:
                bad("two_shards", f"{key} under map {version} answered by {sorted(shards)}")
        highest = None
        for at, version, shard in seen:
            if highest is not None and version < highest[0]:
                bad("shard_regressions",
                    f"{key} answered by {shard} under map {version} at {at}, "
                    f"after {highest[1]} under map {highest[0]}")
            if highest is None or version > highest[0]:
                highest = (version, shard)

    acked = {}
    for key, record in sorted(keys.items()):
        counts["writes"] += len(record["sent"])
        counts["acked"] += len(record["acks"])
        if len(record["gens"]) > 1:
            bad("two_generators", f"{key} by {sorted(record['gens'])}")
        if record["acks"]:
            acked[key] = max(record["acks"])
            counts["acked_keys"] += 1
        else:
            counts["unacked_keys"] += 1
        versions = [
            (n, v) for n, (v, _) in sorted(record["acks"].items()) if v is not None
        ]
        for (n0, v0), (n1, v1) in zip(versions, versions[1:]):
            if v1 <= v0:
                bad("version_regressions", f"{key}: write {n0} got {v0}, write {n1} got {v1}")

    first = None
    for target, listed in sorted(listings.items()):
        seen = set()
        for key in listed:
            if key in seen:
                bad("doubled", f"{key} listed twice by {target}")
            seen.add(key)
            if key not in keys:
                bad("unknown", f"{key} listed by {target}, never sent")
        for key in acked:
            if key not in seen:
                bad("missing", f"{key} (acknowledged) not listed by {target}")
        if first is None:
            first = (target, sorted(seen))
        elif sorted(seen) != first[1]:
            bad("listings_differ", f"{target} and {first[0]}")

    by_value = {}
    for key, record in sorted(keys.items()):
        numbers = {value: n for n, (value, _) in record["sent"].items()}
        last = acked.get(key)
        answers = {}
        for target in sorted(values):
            status, body = values[target].get(key, (None, "not read"))
            answers[target] = (status, body)
            where = f"{key} through {target}"
            if status is None:
                if last is not None:
                    bad("unreadable", f"{where}: {body}")
                continue
            if status == 404:
                if last is not None:
                    bad("lost", f"{where}: 404, write {last} acknowledged")
                continue
            if status != 200:
                bad("unreadable", f"{where}: {status} {body!r}")
                continue
            n = numbers.get(body)
            if n is None:
                bad("foreign", f"{where}: {body!r} was never sent for it")
            elif last is not None and n < last:
                bad("stale", f"{where}: write {n}, write {last} acknowledged")
            elif n not in record["acks"]:
                counts["unacked_present"] += 1
        readable = {a for a in answers.values() if a[0] in (200, 404)}
        if len(readable) > 1:
            bad("differ", f"{key}: {sorted(readable, key=str)}")
        by_value[key] = answers

    # A write's first failure to its acknowledgement: the closed window as
    # the writers saw it when the reasons are refusals, a node down when
    # they are connection errors.
    longest = {"seconds": 0.0}
    gave_up = 0
    for key, record in keys.items():
        for n, errs in record["errs"].items():
            if any(reason == "gave-up" for _, reason in errs):
                gave_up += 1
            if n in record["acks"]:
                start = min(t for t, _ in errs)
                seconds = record["acks"][n][1] - start
                if seconds > longest["seconds"]:
                    longest = {
                        "seconds": round(seconds, 3),
                        "key": key,
                        "n": n,
                        "attempts_failed": len(errs),
                        "reasons": sorted({r for _, r in errs}),
                    }
    counts["gave_up"] = gave_up
    ok = all(counts[name] == 0 for name in MUST_BE_ZERO)
    return {
        "ok": ok,
        "two_shards_checked": counts["shard_answers"] > 0,
        "counts": counts,
        "longest_refusal": longest,
        "targets": sorted(values),
        "problems": problems,
    }


def fetch(url, timeout, give_up):
    """GET `url`, retrying a connection error or a 5xx until `give_up`
    seconds. Returns (status, body); status None if it never answered."""
    deadline = time.monotonic() + give_up
    last = "no attempt"
    while True:
        try:
            with urllib.request.urlopen(url, timeout=timeout) as answer:
                return answer.status, answer.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", "replace")
            error.close()
            if error.code < 500:
                return error.code, body
            last = f"{error.code} {body.strip()}"
        except (urllib.error.URLError, OSError) as error:
            last = str(error)
        if time.monotonic() >= deadline:
            return None, last
        time.sleep(0.25)


def list_keys(base, prefix, timeout, give_up, page_size=1000):
    keys, after = [], None
    while True:
        query = {"prefix": prefix}
        if after is not None:
            query["after"] = after
        status, body = fetch(f"{base}/kv?{urllib.parse.urlencode(query)}", timeout, give_up)
        if status != 200:
            raise Bad(f"{base}: listing answered {status} {body!r}")
        page = [line for line in body.split("\n") if line]
        keys.extend(page)
        if len(page) < page_size:
            return keys
        after = page[-1]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--log", action="append", required=True)
    parser.add_argument("--target", action="append", required=True)
    parser.add_argument("--path", default="actor/app")
    parser.add_argument("--actor", default="check", help="app actor prefix")
    parser.add_argument("--prefix", help="listing prefix (default: the logs')")
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--give-up", type=float, default=60.0)
    parser.add_argument("--parallel", type=int, default=8)
    parser.add_argument("--page", type=int, default=1000,
                        help="the most keys one listing answers (the app's 1,000)")
    parser.add_argument("--require-shards", action="store_true",
                        help="fail when no line names the shard that answered")
    parser.add_argument("--json", help="write the report here too")
    args = parser.parse_args(argv)
    try:
        keys, prefixes = read_logs(args.log)
        shard_answers = read_shard_answers(args.log)
        prefix = args.prefix
        if prefix is None:
            if len(prefixes) != 1:
                raise Bad(f"give --prefix: the logs have {sorted(prefixes)}")
            prefix = prefixes.pop()
        listings, values = {}, {}
        for i, target in enumerate(args.target):
            base = "/".join([target.rstrip("/"), args.path.strip("/"), f"{args.actor}{i}"])
            listings[target] = list_keys(base, prefix, args.timeout, args.give_up, args.page)

            def read(key, base=base):
                url = f"{base}/kv/{urllib.parse.quote(key, safe='')}"
                return key, fetch(url, args.timeout, args.give_up)

            with concurrent.futures.ThreadPoolExecutor(args.parallel) as pool:
                values[target] = dict(pool.map(read, sorted(keys)))
    except Bad as error:
        print(f"shardcheck: {error}", file=sys.stderr)
        return 2
    report = judge(keys, listings, values, shard_answers, args.require_shards)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2)
    for problem in report["problems"]:
        print(problem)
    print(json.dumps({k: report[k] for k in
                      ("ok", "two_shards_checked", "counts", "longest_refusal")}))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
