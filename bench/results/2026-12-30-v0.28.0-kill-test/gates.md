# Kill test of 0.28.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The lines of each cell and what makes it void are those of [0.27.0](../2026-12-29-v0.27.0-kill-test/gates.md),**
where nothing else is said here. New are the lines about
[which history is an actor's](../../../docs/protocols/hand-over.md#which-history-is-the-actors), one kind of round, and one
cell that comes back, since what a restore reads changed.

## What runs

- **The published file:** `wasmkeep-0.28.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `6dba5e6e4662296cf173e2aa6fc1e460bf77a73be421d1e19fc17cbaaa7263e4`, of the `wasmkeep` in it
  `7de4e678b783b00a96f56d9b379be3400604498bf46a1d16fed717a88de4789d`. The guests, `ledgerload`
  and the harness are built from the source of the tag. `bench/kill` is that of this commit.
- **The version before,** which the nodes of many deaths begin with: the published 0.27.0,
  checked the same way: the archive
  `cd3d3c0cc53769459d9ee8d131dc1261331618d454b19da1c5ddd6b22d564ae3`, the `wasmkeep` in it
  `e33b3f66ded76b30600fd6ac224ca2f9ebe906766b664fbb892a5981fbedf82f`.
- The same three servers and bucket as for 0.27.0, a new prefix for each cell.

## The cells

About five hours if nothing is run again.

| Part | Cell | What happens | Kills |
| --- | --- | --- | --- |
| 1 | **Many deaths, with an upgrade** | 7,200 s; from 0.27.0 to 0.28.0, finalized and switched, under the load | 39 |
| 1, beside it | **Apps that begin with this version** | 2,280 s; a plain and an encrypted app with files, jobs and limits, created by 0.28.0 | 12 |
| 1, after that one | **A node and its witness** | 12 rounds, 4 of each ending | 24 |
| 1, after those | **Uploads that hang, and what a read said** | 6 rounds `hung`, then 4 rounds `told` | 16 |
| 2, alone | **Starts** | 1,680 s; each node stopped twice in a row, three SIGKILLs | 3 |
| 3, alone | **Old tenures, short history** | 6,900 s with 300 s of history: a, b, c, a, b, c killed, 930 s apart; then a clean stop of a | 6 |

The last one runs with the lines of [0.25.0](../2026-12-28-v0.25.0-kill-test/gates.md). It is asked for when
restores or collection changed ([the plan](../../kill/PLAN.md#what-a-minor-release-needs-again)).
A restore now leaves out what the ownership record says is not the actor's history, and such an object stays in the bucket until
a collection passes it.

## Lines that are new

**Every cell:**

- **Each app goes by its ownership records at the end,** by the last look at which all three nodes were live: its upgrade floor
  is 0.28, its records carry the head, and each node says `history-by-record`. In many deaths this begins
  under the load, when the upgrade is through; in the other cells at the first look or soon after.
- **No actor that no node opens.** Every actor that the bucket lists is read through each node at
  the end, whatever wrote it. And no sleeping actor is one whose restore failed: `wasmkeep_unproven_actors` in the state `stuck` is 0
  at the last look at each node.

**Many deaths:**

- **The upgrade ends within 18 minutes** as the [upgrade page](../../../docs/cluster-upgrades.md#from-027-to-028) says it: all three
  nodes on 0.28.0, both apps finalized, and `kill/main`, whose records carried no head, switched while it runs.
- **No answer to a read is taken back.** Six strict and six `peer-held` actors get five writes each and are then only read, every 5 s,
  each time through the next node. Each answer says the same, and so does the bucket at the end.
- **The ownership record was written once more before an actor ran,** at least once
  (`wasmkeep_ownership_anchors_total`, `written`). A node that takes one of those twelve and dies wrote nothing of it, and
  that is the case it is for. In the other cells the number is reported.

**What a read said stands:** the [seven lines of the plan](../../kill/PLAN.md#what-a-read-said-stands-the-gates), in each of
4 valid rounds. An upload of a dead node lands after another node took the actor and answered a read. In two rounds the node
that answered is killed after that, in two it stops cleanly.

## Before the servers

All of it but the last cell was tried on one workstation, short, with these published files and a bucket there. The rounds `told`
pass with 0.28.0. With 0.27.0 the same round fails: what the read had answered is gone, in the bucket and through the next
node. The short form of many deaths ended a minute after the switch, too soon to show the new lines about the ownership
records; its other lines passed.

## Reported and not judged

What is reported for 0.27.0. The time from a kill to the first acknowledged write stands beside 0.27.0, by
`bench/kill/pause.py`, and so does the time of a strict write. Both runs have the same company on the machines during many deaths. **A somewhat longer
pause is expected:** once an app goes by its records, a wake can wait for three more requests to the bucket, one after the other.

New: the records written before an actor ran, the late uploads left out and the sleeping actors gone through, for each cell;
and how often a node said that its clock is off.
