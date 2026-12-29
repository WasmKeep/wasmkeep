#!/usr/bin/env python3
"""What listing long histories costs, page by page, outside any node
(bench/results/2026-12-24-v0.18.3-restore-reads/README.md).

    pages.py --bucket s3://BUCKET/PREFIX --under state/kill/main/actors/t --actors 40 --at-once 1 --at-once 40

Lists the histories of that many actors as a restore does: every page of 1,000
keys after the one before it, on one kept-open connection an actor. With several
--at-once, does the whole of it once for each. Prints the time of a page and of an
actor's whole listing. Reads only. Bucket settings from AWS_*. Standard library
only.
"""

import argparse
import concurrent.futures
import datetime
import hashlib
import hmac
import http.client
import os
import re
import statistics
import time
import urllib.parse


class Bucket:
    def __init__(self, name):
        self.where, self.name = urllib.parse.urlsplit(os.environ["AWS_ENDPOINT"]), name
        kind = http.client.HTTPConnection if self.where.scheme == "http" else http.client.HTTPSConnection
        self.con = kind(self.where.netloc, timeout=30)

    def page(self, **asked):
        """One LIST: (body, seconds)."""
        begun = time.monotonic()
        status, body = self.get("", {"list-type": "2", **asked})
        if status != 200:
            raise RuntimeError(f"http {status}: {body[:200]}")
        return body, time.monotonic() - begun

    def get(self, key, asked=None):
        """As `raw`, for a text."""
        status, body = self.raw(key, asked)
        return status, body.decode()

    def raw(self, key, asked=None):
        """One signed GET of the bucket, or of an object in it: (status, bytes)."""
        env = os.environ
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        scope = "/".join([now[:8], env["AWS_REGION"], "s3", "aws4_request"])
        query = urllib.parse.urlencode(sorted((asked or {}).items()), quote_via=urllib.parse.quote, safe="")
        empty = hashlib.sha256(b"").hexdigest()
        head = {"host": self.where.netloc, "x-amz-content-sha256": empty, "x-amz-date": now}
        names = ";".join(head)
        path = "/".join(["", self.name, *([urllib.parse.quote(key)] if key else [])])
        text = "\n".join(["GET", path, query, *(f"{k}:{v}" for k, v in head.items()), "", names, empty])
        text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(text.encode()).hexdigest()])
        key = ("AWS4" + env["AWS_SECRET_ACCESS_KEY"]).encode()
        for part in (*scope.split("/"), text):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        who = "/".join([env["AWS_ACCESS_KEY_ID"], scope])
        head["authorization"] = f"AWS4-HMAC-SHA256 Credential={who}, SignedHeaders={names}, Signature={key.hex()}"
        self.con.request("GET", "?".join([path, query]) if query else path, headers=head)
        answer = self.con.getresponse()
        return answer.status, answer.read()


def tags(body, name):
    return re.findall(f"<{name}>([^<]*)<", body)


def whole(name, prefix):
    """Every page of one actor's history: (keys, bytes, the time of each page)."""
    bucket, more, keys, size, took = Bucket(name), {}, 0, 0, []
    while True:
        body, seconds = bucket.page(prefix=prefix, **more)
        keys += len(tags(body, "Key"))
        size += len(body)
        took.append(seconds)
        token = tags(body, "NextContinuationToken")
        if not token:
            return keys, size, took
        more = {"continuation-token": token[0]}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--under", required=True)
    parser.add_argument("--actors", type=int, default=40)
    parser.add_argument("--at-once", type=int, action="append", required=True)
    args = parser.parse_args()
    name, _, prefix = args.bucket.removeprefix("s3://").partition("/")
    body, _ = Bucket(name).page(prefix=f"{prefix}/{args.under}/", delimiter="/")
    actors = [p for p in tags(body, "Prefix") if p.rstrip("/") != f"{prefix}/{args.under}"][: args.actors]
    for at_once in args.at_once:
        begun = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(at_once) as pool:
            got = list(pool.map(lambda p: whole(name, p), actors))
        pages = sorted(t for _, _, took in got for t in took)
        each = sorted(sum(took) for _, _, took in got)
        print(f"{len(actors)} actors, {at_once} at once: {sum(k for k, _, _ in got)} keys in {len(pages)} pages, "
              f"{sum(s for _, s, _ in got) / 1e6:.0f} MB; a page p50 {statistics.median(pages) * 1000:.0f} ms, "
              f"p90 {pages[int(len(pages) * .9)] * 1000:.0f}; an actor's whole listing p50 {statistics.median(each):.1f} s, "
              f"worst {each[-1]:.1f}; all in {time.monotonic() - begun:.1f} s")


if __name__ == "__main__":
    main()
