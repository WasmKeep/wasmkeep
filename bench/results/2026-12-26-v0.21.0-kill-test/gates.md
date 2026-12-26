# A short kill test of 0.21.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**It is short on purpose: one cell, many deaths, and it is not the kill test that
[the plan](../../kill/PLAN.md#what-a-minor-release-needs-again) asks of a minor release.**
Old tenures, a node and its witness, uploads that hang and Starts are not run. The last
version that had all of its cells is [0.19.0](../2026-12-25-v0.19.0-kill-test/README.md).
What is new is that the nodes are upgraded under the load.

## What runs

- **The published file:** `wasmkeep-0.21.0-x86_64-unknown-linux-gnu.tar.gz`, checked
  against the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `2171e8b5f083b70c511340c941716a5a3a21275d0cdc8a8d8aa721a2d0144a9d`, of the `wasmkeep` in it `8d3ad8059e972aa8dd5df960b341af00966f37ea5bdabc1f3735c4a9456b339c`. Added here once it was published and before
  the first cell. The guests, `ledgerload` and the harness are built from the source of the tag, `c8e53df9c`.
- **The version before,** which the nodes begin with: the published 0.20.2, checked the
  same way: the archive `dbf23db89ade70274f2e34bfaa7718be555d9af0857b7e28e981cb247ca79b22`,
  the `wasmkeep` in it `72a4fdc0b9eb8a776afd66c063a24b65e2c5442c5e70baa3643d6aba07730501`.
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each, mutual TLS
  between nodes, one bucket at OVHcloud Object Storage in the same region, a new prefix
  for each cell. The machines also run another small service, which is not touched.
- The two apps, the classes and the load of [0.19.0](../2026-12-25-v0.19.0-kill-test/gates.md).

## The cells

| Cell | What happens | Kills |
| --- | --- | --- |
| **The relay's trial** | one round `hung` on 0.21.0. It does not count | 1 |
| **Many deaths, with an upgrade** | 7,200 s, a node killed every 180 s in turn, down for 75 s, each node with 2.5 CPUs and 3 GB | 39 |

**The upgrade.** The apps are deployed and finalized with 0.20.2, and all three nodes begin
with it. Each comes back as 0.21.0 after its first death, so a at 3, b at 6 and c at 9
minutes, and the two versions run together for about six and a half minutes. Once all three run 0.21.0, both
apps are finalized at 0.21, the load and the kills going on. Every later start is 0.21.0. It is harsher
than the documented upgrade in that a node is killed and not stopped, and it is one path
only: from the version before.

## Pass

One failed line fails the cell. Nothing is run again until green: the cause is looked for,
and the failure is published with the rest.

- Lines 1 to 5 and 7 to 9 of [0.19.0](../2026-12-25-v0.19.0-kill-test/gates.md#pass-all-of-these-exactly),
  over the whole two hours, the upgrade included.
- **The upgrade ends under the load:** all three nodes on 0.21.0 and both apps finalized
  within 18 minutes of the start.

Reported and not judged: when each node came back as 0.21.0, when the apps were finalized,
how long a write waited.

## Void

As for many deaths in 0.19.0; and if a node did not begin with 0.20.2, or began with
anything but 0.21.0 later. A void cell is run again at most once, and both are listed.

**Everything stops** if one of the other service's two pages does not answer for 30 s, its
process changes, a disk is 80 % full, a machine has less than 1,000 MB of memory left for
30 s or less than 5 % of its CPU idle over 5 minutes. What was cut is void.

## Before the servers

Tried on one workstation, short: three systems of their own, a bucket behind a delay of
15 ms, 540 s with three kills, the published 0.20.2 and a build of the tag. It passed: the
last node came back as the new version after its death, and both apps were finalized
within 51 s of that. And the two new lines can fail: with the upgrade's end taken out of a copy
of that run the verdict was FAIL, and with a node that had begun with the new version VOID.
