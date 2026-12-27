# A short kill test of 0.23.1: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**It is short on purpose: one cell, many deaths, and it is not the kill test that
[the plan](../../kill/PLAN.md#what-a-minor-release-needs-again) asks of a minor release.**
Old tenures, a node and its witness, uploads that hang and Starts are not run. The last
version that had all of its cells is [0.19.0](../2026-12-25-v0.19.0-kill-test/README.md).
As for [0.21.0](../2026-12-26-v0.21.0-kill-test/README.md), the nodes are upgraded under the load.

## What runs

- **The published file:** `wasmkeep-0.23.1-x86_64-unknown-linux-gnu.tar.gz`, checked
  against the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `b74956ca2c52a51a7f1c533d27a7a3340ce8c8040f009db4d87f8683d9c7aaef`, of the `wasmkeep` in it `06db3588d5b81c05476c5ea43936a07334ee3382f5519be2c9311d443a855d89`. Added here once it was published and before
  the first cell. The guests, `ledgerload` and the harness are built from the source of the tag.
- **The version before,** which the nodes begin with: the published 0.22.0, checked the
  same way: the archive `f2020fe0f15a1d2fccda92d40b5b5c734f936fffdd4b75b92d71c9fe96c927cc`,
  the `wasmkeep` in it `dd7c22f6d87f17430fc1af88aead29fa67ae50947a85ad9e034122a28af14dc4`.
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each, mutual TLS
  between nodes, one bucket at OVHcloud Object Storage in the same region, a new prefix
  for each cell. The machines also run another small service, which is not touched.
- The two apps, the classes and the load of [0.19.0](../2026-12-25-v0.19.0-kill-test/gates.md).

## The cells

| Cell | What happens | Kills |
| --- | --- | --- |
| **The relay's trial** | one round `hung` on 0.23.1. It does not count | 1 |
| **Many deaths, with an upgrade** | 7,200 s, a node killed every 180 s in turn, down for 75 s, each node with 2.5 CPUs and 3 GB | 39 |

**The upgrade.** The apps are deployed and finalized with 0.22.0, and all three nodes begin
with it. Each comes back as 0.23.1 after its first death, so a at 3, b at 6 and c at 9
minutes, and the two versions run together for about six and a half minutes. Once all three run 0.23.1, both
apps are finalized at 0.23, the load and the kills going on. Every later start is 0.23.1. It is harsher
than the documented upgrade in that a node is killed and not stopped, and it is one path
only: from the version before.

## Pass

One failed line fails the cell. Nothing is run again until green: the cause is looked for,
and the failure is published with the rest.

- Lines 1 to 5 and 7 to 9 of [0.19.0](../2026-12-25-v0.19.0-kill-test/gates.md#pass-all-of-these-exactly),
  over the whole two hours, the upgrade included.
- **The upgrade ends under the load:** all three nodes on 0.23.1 and both apps finalized
  within 18 minutes of the start.

Reported and not judged: when each node came back as 0.23.1, when the apps were finalized,
how long a write waited.

## Void

As for many deaths in 0.19.0; and if a node did not begin with 0.22.0, or began with
anything but 0.23.1 later. A void cell is run again at most once, and both are listed.

**Everything stops** if one of the other service's two pages does not answer for 30 s, its
process changes, a disk is 80 % full, a machine has less than 1,000 MB of memory left for
30 s or less than 5 % of its CPU idle over 5 minutes. What was cut is void.

## Before the servers

Tried on one workstation, short: three systems of their own, a bucket behind a delay of
15 ms, both published files. The relay's round passed. So did 540 s with three kills: all
three nodes came back as 0.23.1, and both apps were finalized under the load. That the
two lines about the upgrade can fail was shown for
[0.21.0](../2026-12-26-v0.21.0-kill-test/gates.md#before-the-servers); the harness and
`bench/kill` are the same files, byte for byte.
