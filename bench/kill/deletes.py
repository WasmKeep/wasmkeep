#!/usr/bin/env python3
"""How long the bucket takes to delete, outside any node.

    deletes.py --bucket s3://BUCKET/PREFIX --seconds 600 --out FILE

In turn, until the time is up: puts small objects under PREFIX/deletes/ and deletes
them again by one DeleteObjects of 1 key, of 100 and of 1,000, by 20 single DELETEs,
and by 20 DeleteObjects of 100 keys at once, as many actors cleaning up together do.
Each request waits 60 s for its answer; one line for each goes to FILE: what, how many
keys, how many at once, seconds, and the status or why there was none. Removes nothing
but what it put. Bucket settings from AWS_*. Standard library only.
"""

import argparse
import base64
import concurrent.futures
import csv
import datetime
import hashlib
import hmac
import http.client
import os
import re
import statistics
import sys
import threading
import time
import urllib.parse

WAIT = 60
LOST = 30  # seconds after which a node gives such a request up
local = threading.local()


def signed(method, bucket, key, query, body):
    """One signed request: (seconds, status or None, body or why). One connection a thread."""
    env = os.environ
    where = urllib.parse.urlsplit(env["AWS_ENDPOINT"])
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    scope = "/".join([now[:8], env["AWS_REGION"], "s3", "aws4_request"])
    path = "/".join(["", bucket, *([urllib.parse.quote(key)] if key else [])])
    digest = hashlib.sha256(body).hexdigest()
    head = {"host": where.netloc, "x-amz-content-sha256": digest, "x-amz-date": now}
    if method == "POST":
        head = {"content-md5": base64.b64encode(hashlib.md5(body).digest()).decode(), **head}
    names = ";".join(head)
    text = "\n".join([method, path, query, *(f"{k}:{v}" for k, v in head.items()), "", names, digest])
    text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(text.encode()).hexdigest()])
    secret = ("AWS4" + env["AWS_SECRET_ACCESS_KEY"]).encode()
    for part in (*scope.split("/"), text):
        secret = hmac.new(secret, part.encode(), hashlib.sha256).digest()
    who = "/".join([env["AWS_ACCESS_KEY_ID"], scope])
    head["authorization"] = f"AWS4-HMAC-SHA256 Credential={who}, SignedHeaders={names}, Signature={secret.hex()}"
    begun = time.monotonic()
    try:
        if getattr(local, "con", None) is None:
            kind = http.client.HTTPConnection if where.scheme == "http" else http.client.HTTPSConnection
            local.con = kind(where.netloc, timeout=WAIT)
        local.con.request(method, "?".join([path, query]) if query else path, body=body, headers=head)
        answer = local.con.getresponse()
        text = answer.read().decode()
        return time.monotonic() - begun, answer.status, text
    except (OSError, http.client.HTTPException) as error:
        local.con = None
        return time.monotonic() - begun, None, type(error).__name__


def put(bucket, key):
    for _ in range(5):
        if signed("PUT", bucket, key, "", b"x" * 2048)[1] == 200:
            return
        time.sleep(1)
    raise RuntimeError("the bucket takes no objects")


def bulk(bucket, keys):
    """One DeleteObjects; an answer that names an error is no success."""
    body = "<Delete><Quiet>true</Quiet>" + "".join(f"<Object><Key>{k}</Key></Object>" for k in keys) + "</Delete>"
    took, status, text = signed("POST", bucket, "", "delete=", body.encode())
    if status == 200 and "<Error>" in text:
        return took, f"200 with {text.count('<Error>')} errors: {re.findall('<Code>([^<]*)<', text)[0]}"
    return took, status if status else text


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--seconds", type=float, default=600)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    bucket, _, prefix = args.bucket.removeprefix("s3://").partition("/")
    if not prefix:
        parser.error("a prefix of its own is needed")
    made, end, results = 0, time.monotonic() + args.seconds, []
    with concurrent.futures.ThreadPoolExecutor(20) as pool, open(args.out, "w", encoding="utf-8", newline="") as out:
        table = csv.writer(out)
        table.writerow(["at", "what", "keys", "at_once", "seconds", "answer"])

        def keys(many):
            nonlocal made
            mine = [f"{prefix}/deletes/{n:08}" for n in range(made, made + many)]
            made += many
            list(pool.map(lambda k: put(bucket, k), mine))
            return mine

        def note(what, many, at_once, took, answer):
            table.writerow([datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S"), what, many, at_once, f"{took:.3f}", answer])
            out.flush()
            results.append(((what, many, at_once), took, answer))

        while time.monotonic() < end:
            for many in (1, 100, 1000):
                note("DeleteObjects", many, 1, *bulk(bucket, keys(many)))
            for key in keys(20):
                took, status, text = signed("DELETE", bucket, key, "", b"")
                note("DELETE", 1, 1, took, status if status else text)
            mine = keys(2000)
            for took, answer in pool.map(lambda n: bulk(bucket, mine[n * 100:n * 100 + 100]), range(20)):
                note("DeleteObjects", 100, 20, took, answer)
    for kind in sorted({k for k, _, _ in results}, key=str):
        took = sorted(t for k, t, _ in results if k == kind)
        bad = [a for k, _, a in results if k == kind and a not in (200, 204)]
        print(f"{kind[0]}, {kind[1]} keys, {kind[2]} at once: {len(took)} requests, p50 {statistics.median(took):.3f} s, p90 {took[int(len(took) * .9)]:.3f}, "
              f"worst {took[-1]:.3f}; {sum(t > LOST for t in took)} over {LOST} s, {len(bad)} without a good answer {sorted(set(map(str, bad)))[:3]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
