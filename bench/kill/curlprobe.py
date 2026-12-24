#!/usr/bin/env python3
"""The same small GET by plain `curl`, straight to the bucket and through relay.py,
at the same moment (bench/results/2026-12-24-v0.18.3-restore-reads/gates.md).

    curlprobe.py --bucket s3://BUCKET/PREFIX --relay IP:PORT --folder DIR --out FILE

Writes one object of 1.2 KB under PREFIX/probe/, signs one GET of it for some
hours, and each second starts two `curl` side by side, each on a connection of its
own: `direct`, and `relay` (`--connect-to` the relay, so that name, certificate and
request are the same). No client of ours is in them. One line each:

    start_ms ROUTE connect_ms tls_ms first_byte_ms total_ms status

`first_byte_ms` counts from the request sent (after TLS): what the bucket took,
with one round trip. The signed address is given to curl in a file only this user
can read, never on a command line. Bucket settings come from AWS_*. Standard
library only.
"""

import argparse
import datetime
import hashlib
import hmac
import os
import pathlib
import subprocess
import sys
import time
import urllib.parse
import urllib.request

FORMAT = "%{time_connect} %{time_appconnect} %{time_starttransfer} %{time_total} %{http_code}"


def signed(method, bucket, key, seconds):
    """An address for METHOD on the object, good for that long (AWS SigV4, in the
    query, path style)."""
    env = os.environ
    where = urllib.parse.urlsplit(env["AWS_ENDPOINT"])
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    scope = "/".join([now[:8], env["AWS_REGION"], "s3", "aws4_request"])
    path = urllib.parse.quote("/".join(["", bucket, key]))
    query = urllib.parse.urlencode(sorted({
        "X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": "/".join([env["AWS_ACCESS_KEY_ID"], scope]),
        "X-Amz-Date": now, "X-Amz-Expires": str(seconds), "X-Amz-SignedHeaders": "host"}.items()), quote_via=urllib.parse.quote)
    asked = "\n".join([method, path, query, f"host:{where.netloc}", "", "host", "UNSIGNED-PAYLOAD"])
    text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(asked.encode()).hexdigest()])
    key_ = ("AWS4" + env["AWS_SECRET_ACCESS_KEY"]).encode()
    for part in (*scope.split("/"), text):
        key_ = hmac.new(key_, part.encode(), hashlib.sha256).digest()
    return where._replace(path=path, query=f"{query}&X-Amz-Signature={key_.hex()}").geturl(), where


def line(route, at, done):
    try:
        connect, tls, first, total, status = done.communicate(timeout=15)[0].split()
    except (ValueError, subprocess.TimeoutExpired):
        done.kill()
        return f"{at} {route} - - - - none"
    ms = [float(t) * 1000 for t in (connect, tls, first, total)]
    return f"{at} {route} {ms[0]:.2f} {ms[1]:.2f} {ms[2] - max(ms[0], ms[1]):.2f} {ms[3]:.2f} {status}"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--relay", required=True)
    parser.add_argument("--folder", type=pathlib.Path, required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    bucket, _, prefix = args.bucket.removeprefix("s3://").partition("/")
    key = f"{prefix}/probe/curl-{os.uname().nodename}-{os.getpid()}"
    put, where = signed("PUT", bucket, key, 300)
    with urllib.request.urlopen(urllib.request.Request(put, data=b"x" * 1200, method="PUT"), timeout=30) as answer:
        assert answer.status == 200, answer.status
    config = args.folder / f"curl-{os.getpid()}"
    config.touch(mode=0o600)
    config.write_text(f'url = "{signed("GET", bucket, key, 6 * 3600)[0]}"\n', encoding="utf-8")
    port = where.port or (443 if where.scheme == "https" else 80)
    common = ["curl", "-s", "-o", "/dev/null", "-m", "10", "-w", FORMAT, "-K", str(config)]
    routes = {"direct": common, "relay": [*common, "--connect-to", f"{where.hostname}:{port}:{args.relay}"]}
    try:
        with open(args.out, "a", encoding="utf-8", buffering=1) as out:
            while True:
                begun, at = time.monotonic(), time.time_ns() // 1_000_000
                running = {route: subprocess.Popen(command, stdout=subprocess.PIPE, text=True) for route, command in routes.items()}
                for route, done in running.items():
                    out.write(line(route, at, done) + "\n")
                time.sleep(max(0, 1 - (time.monotonic() - begun)))
    finally:
        config.unlink()


if __name__ == "__main__":
    sys.exit(main())
