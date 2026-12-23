#!/usr/bin/env python3
"""Tests for .github/cla/cla.sh `queue` mode, against a fake `gh`.

A merge queue entry's branch is refs/heads/gh-readonly-queue/main/pr-N-SHA,
where SHA is the entry's base on main, not the pull request's head: the
check must take only the pull request's number from it and evaluate that
pull request's current head.

Run: python3 -I scripts/test_cla.py
"""

import base64
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
CLA_SH = ROOT / ".github" / "cla" / "cla.sh"
REPO = "WasmKeep/wasmkeep"

# Answers `gh api` from a JSON state file and logs each call. With --jq the
# answer goes through jq -r, as gh prints it.
FAKE_GH = r'''
import json, os, subprocess, sys
args = sys.argv[1:]
assert args[0] == "api", args
args = args[1:]
method, jq, body_file, path = "GET", None, None, None
i = 0
while i < len(args):
    a = args[i]
    if a == "-X": method = args[i + 1]; i += 2; continue
    if a == "--jq": jq = args[i + 1]; i += 2; continue
    if a == "--input": body_file = args[i + 1]; i += 2; continue
    if a == "--paginate": i += 1; continue
    path = a; i += 1
state = json.load(open(os.environ["FAKE_GH_STATE"]))
log = {"method": method, "path": path}
if body_file:
    log["body"] = json.load(open(body_file))
with open(os.environ["FAKE_GH_LOG"], "a") as f:
    f.write(json.dumps(log) + "\n")
failures = state.get("failures", {}).get(method + " " + path, [])
if failures:
    failure = failures.pop(0)
    with open(os.environ["FAKE_GH_STATE"], "w") as f:
        json.dump(state, f)
    sys.stdout.write(failure.get("stdout", ""))
    sys.stderr.write(f"gh: request failed (HTTP {failure['status']})\n")
    sys.exit(1)
route = path.split("?")[0].split("/")[3:]
repo = os.environ["FAKE_GH_REPO"]
assert path.startswith("repos/" + repo + "/"), path
if method == "POST" and route[0] == "statuses":
    out = {}
elif route[0] == "contents":
    out = state["store"]
elif route == ["pulls"]:
    out = [p for p in state["pulls"].values() if p["state"] == "open"]
elif route[0] == "pulls" and len(route) == 2:
    if route[1] not in state["pulls"]:
        sys.stderr.write("HTTP 404: Not Found\n"); sys.exit(1)
    out = state["pulls"][route[1]]
elif route[0] == "pulls" and route[2] == "commits":
    out = state["commits"][route[1]]
else:
    sys.stderr.write("fake gh: no route for " + path + "\n"); sys.exit(1)
text = json.dumps(out)
if jq is not None:
    text = subprocess.run(["jq", "-r", jq], input=text, capture_output=True,
                          text=True, check=True).stdout
    sys.stdout.write(text)
else:
    print(text)
'''

BASE = "02afffef086478b6086eaa36b2c8864e975b0ada"   # the entry's base on main
HEAD = "381876d1fb0423d9621cc2ed8123463c4053f20a"   # the pull request's head
ENTRY = "9c1e5d0f3b7a2c4e6d8f0a1b3c5d7e9f1a2b3c4d"  # the entry's own commit
QUEUE_REF = f"refs/heads/gh-readonly-queue/main/pr-762-{BASE}"

SIGNER = {"id": 101, "login": "signer", "type": "User"}
STRANGER = {"id": 202, "login": "stranger", "type": "User"}


def store(ids):
    doc = {"signedContributors": [{"id": i, "name": f"user{i}"} for i in ids]}
    return {"sha": "f" * 40,
            "content": base64.b64encode(json.dumps(doc).encode()).decode()}


def pull(number, head, user, state="open"):
    return {"number": number, "state": state, "head": {"sha": head},
            "commits": 1, "user": user}


def commit(sha, author):
    return {"sha": sha, "author": author, "commit": {"message": "change\n"}}


class Queue(unittest.TestCase):
    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        bin_dir = self.dir / "bin"
        bin_dir.mkdir()
        gh = bin_dir / "gh"
        gh.write_text(f"#!{sys.executable}\n" + FAKE_GH)
        gh.chmod(0o755)
        sleep = bin_dir / "sleep"
        sleep.write_text("#!/bin/sh\nexit 0\n")
        sleep.chmod(0o755)
        self.bin = bin_dir
        self.log = self.dir / "gh.log"
        self.state_file = self.dir / "state.json"

    def run_queue(self, state, queue_ref=QUEUE_REF):
        self.state_file.write_text(json.dumps(state))
        env = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(self.dir),
            "FAKE_GH_STATE": str(self.state_file),
            "FAKE_GH_LOG": str(self.log),
            "FAKE_GH_REPO": REPO,
            "REPO": REPO,
            "SCRIPT_REF": BASE,
            "SIGNATURES_BRANCH": "cla-signatures",
            "SIGNATURES_PATH": "signatures/cla.json",
            "CLA_PATH": "CLA.md",
            "EXEMPT_IDS": "",
            "PHRASE": "I have read the CLA and I agree to it.",
            "QUEUE_REF": queue_ref,
            "QUEUE_SHA": ENTRY,
        }
        proc = subprocess.run(["bash", str(CLA_SH), "queue"], env=env,
                              capture_output=True, text=True, timeout=60)
        calls = []
        if self.log.exists():
            calls = [json.loads(line) for line in self.log.read_text().splitlines()]
        statuses = [(c["path"].rsplit("/", 1)[1], c["body"]["state"])
                    for c in calls if c["method"] == "POST"]
        return proc, statuses

    def signed_state(self, failures):
        return {
            "pulls": {"762": pull(762, HEAD, SIGNER)},
            "commits": {"762": [commit(HEAD, SIGNER)]},
            "store": store([SIGNER["id"]]),
            "failures": failures,
        }

    def calls_to(self, method, path):
        return [c for c in map(json.loads, self.log.read_text().splitlines())
                if c["method"] == method and c["path"] == path]

    def test_temporary_read_failure_recovers_before_evaluation(self):
        path = f"repos/{REPO}/pulls/762"
        proc, statuses = self.run_queue(self.signed_state({
            "GET " + path: [{"status": 503}],
        }))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(statuses, [(HEAD, "success"), (ENTRY, "success")])

    def test_failed_paginated_output_is_discarded_before_retry(self):
        path = f"repos/{REPO}/pulls?state=open&per_page=100"
        proc, statuses = self.run_queue(self.signed_state({
            "GET " + path: [{"status": 502, "stdout": '{"incomplete":'}],
        }))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(len(self.calls_to("GET", path)), 2)
        self.assertEqual(statuses, [(HEAD, "success"), (ENTRY, "success")])

    def test_persistent_temporary_failure_stops_after_three_reads(self):
        path = f"repos/{REPO}/pulls/762"
        proc, statuses = self.run_queue(self.signed_state({
            "GET " + path: [{"status": 504}] * 4,
        }))
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(self.calls_to("GET", path)), 3)
        self.assertEqual(statuses, [(ENTRY, "error")])

    def test_permanent_read_failures_are_not_retried(self):
        path = f"repos/{REPO}/pulls/762"
        for code in (401, 403, 404):
            with self.subTest(code=code):
                if self.log.exists():
                    self.log.unlink()
                proc, statuses = self.run_queue(self.signed_state({
                    "GET " + path: [{"status": code}],
                }))
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(len(self.calls_to("GET", path)), 1)
                self.assertEqual(statuses, [(ENTRY, "error")])

    def test_status_writes_are_not_retried(self):
        path = f"repos/{REPO}/statuses/{HEAD}"
        proc, statuses = self.run_queue(self.signed_state({
            "POST " + path: [{"status": 503}],
        }))
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(self.calls_to("POST", path)), 1)
        self.assertEqual(statuses, [(HEAD, "success")])

    def test_real_shaped_ref_evaluates_the_current_head(self):
        # The ref's SHA is the base, which differs from the head: the
        # entry still passes, with the status on the head and the entry.
        proc, statuses = self.run_queue({
            "pulls": {"762": pull(762, HEAD, SIGNER)},
            "commits": {"762": [commit(HEAD, SIGNER)]},
            "store": store([SIGNER["id"]]),
        })
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(statuses, [(HEAD, "success"), (ENTRY, "success")])
        self.assertNotIn(BASE, [sha for sha, _ in statuses])

    def test_unsigned_contributor_fails_the_entry(self):
        proc, statuses = self.run_queue({
            "pulls": {"762": pull(762, HEAD, SIGNER)},
            "commits": {"762": [commit(HEAD, STRANGER)]},
            "store": store([SIGNER["id"]]),
        })
        self.assertEqual(statuses, [(HEAD, "failure"), (ENTRY, "failure")])

    def test_the_summary_shows_a_trailers_text_as_code(self):
        # A name that is not an address, an account name taken from an
        # address, and a name with a backtick: none of it is Markdown.
        link = "[CLA](https://example.test)"
        change = commit(HEAD, STRANGER)
        change["commit"]["message"] = (
            "change\n\n"
            f"Co-authored-by: {link} x\n"
            f"Co-authored-by: a`{link}` <nobody@example.test>\n"
            f"Co-authored-by: Zo\u00eb <7+{link}@users.noreply.github.com>\n"
            f"Co-authored-by: Robot <8+{link}[bot]@users.noreply.github.com>\n"
            "Co-authored-by: Helper <9+helper[bot]@users.noreply.github.com>\n"
            "Co-authored-by: <nobody@example.test>\n"
            f"Co-authored-by: {'n' * 500} <nobody@example.test>\n")
        proc, statuses = self.run_queue({
            "pulls": {"762": pull(762, HEAD, SIGNER)},
            "commits": {"762": [change]},
            "store": store([SIGNER["id"]]),
        })
        self.assertEqual(statuses, [(HEAD, "failure"), (ENTRY, "failure")])
        items = [l for l in proc.stdout.splitlines() if l.startswith("- ")]
        self.assertEqual(len(items), 8, proc.stdout)
        for item in items:
            # Outside code (`...`), nothing of a link is left.
            outside = "".join(item.split("`")[::2])
            self.assertEqual(item.count("`") % 2, 0, item)
            self.assertNotIn("](", outside)
            self.assertNotIn("example.test", outside)
            self.assertLess(len(item), 300)
        text = "\n".join(items)
        self.assertIn("- @stranger has not signed", text)
        self.assertIn("- @helper[bot] is a bot", text)
        self.assertIn(f"`{link} x` (commit", text)
        self.assertIn("(no name) (commit", text)

    def test_closed_pull_request_fails_the_entry_only(self):
        proc, statuses = self.run_queue({
            "pulls": {"762": pull(762, HEAD, SIGNER, state="closed")},
            "commits": {"762": [commit(HEAD, SIGNER)]},
            "store": store([SIGNER["id"]]),
        })
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(statuses, [(ENTRY, "failure")])

    def test_branch_of_another_shape_fails_the_entry(self):
        for ref in ("refs/heads/main", "refs/heads/gh-readonly-queue/main/pr-762",
                    f"refs/heads/gh-readonly-queue/main/pr-x-{BASE}"):
            with self.subTest(ref=ref):
                if self.log.exists():
                    self.log.unlink()
                proc, statuses = self.run_queue({"pulls": {}, "commits": {},
                                                 "store": store([])}, queue_ref=ref)
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(statuses, [(ENTRY, "failure")])


if __name__ == "__main__":
    unittest.main(verbosity=2)
