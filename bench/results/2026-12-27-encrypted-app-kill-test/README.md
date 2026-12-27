# The kill test with an encrypted app: what came of it

Run on 2026-12-26 and 27 on three servers and a real bucket. `seal` and `wide` ran first, after [their gates](gates.md)
were committed. Then one rule was built anew, and `half` and `seal` ran with the later build, after
[theirs](gates-2.md).

| Cell | Result |
| --- | --- |
| `seal`, the first build | **passed** ([every line of it](seal-verdict.txt)) |
| `wide`, the first build | **passed** ([every line of it](wide-verdict.txt)) |
| `half`, the later build | **passed** ([every line of it](half-verdict.txt)) |
| `seal`, the later build | **passed** ([every line of it](seal-2-verdict.txt)) |

## `half`

From 01:50 to 02:11 UTC. An app of 33 actors under constant writes, in the states in which a node could take an encrypted
app for one that is not.

- **`state seal` cut in the middle, and every node started again:** each refused the app within 4 s and said why, and no
  write was acknowledged for the half minute that the cell waited. The command, run again, went on from there, and the
  nodes served the app by themselves.
- **An older state of the app's encryption put back:** every node refused the app within 34 s, one that started beside it
  too. Until then they went on encrypting. With the right one back they went on.
- **Nothing in the clear** among the 2,984 objects of history that the bucket dates after the app was encrypted.
- **A request to the nodes put back 11 minutes later:** all three said that it was put back, and none acted on it.
- 16,215 acknowledged writes, none missing, none twice.

## `seal`, with the later build

From 02:15 to 03:13 UTC, the same cell and the same gates as below, nine nodes killed at the same places.

- **47,807 acknowledged writes**, none missing, none twice, in every reading. The longest wait for an
  acknowledgement was 31 s.
- **Nothing in the clear is left:** 2,963 plain objects before the conversion, none after it in the 13,842 objects of the
  three prefixes, nor the secrets key.
- `cluster status` said that `--finish` can run 22 minutes after `state seal`, and 16 minutes after the restore of the whole
  app. `--finish` took 166 s after the conversion.

## `seal`, with the first build

From 22:00 to 22:59 UTC. An app of 33 actors was converted, its data key rotated, three actors and then the whole
app restored, while it was written to and nine nodes were killed.

- **47,827 acknowledged writes**, none missing, none twice, in every reading: the bucket at once, each node, the
  bucket after the stop, and a restore in another prefix with only a copy of the secrets key. The longest wait for an
  acknowledgement was 31 s. 22 writes were given up by the three restores of an actor, as they are meant to.
- **A node was killed in the middle** of `state seal`, `state seal --finish`, `state rotate-key`,
  `state rotate-key --finish` and two of the restores. Each command ended with 0.
- **Nothing in the clear is left.** Before the conversion a reading of the bucket found 2,979 plain objects; after it
  none, in the 13,911 objects of the three prefixes, nor the secrets key.
- **How long it took:** `cluster status` said that `--finish` can run 22 minutes after `state seal`, and 16 minutes after
  the restore of the whole app that followed the rotation. In each are the 10 minutes for which old history is kept here, and the
  nodes go over the history every 10. `--finish` then took 170 s and 162 s, of which 120 s is the wait for what a node
  may still be sending. For 33 actors: it says nothing of many.

## `wide`

From 23:05 to 00:29 UTC. 100,000 actors of an encrypted app, each with one write, made in 1,300 s.

- **`state seal --finish` read all of their history, 223,422 objects, in 308 s**, of which 120 s is the wait for what a
  node may still be sending. The command used 34 MiB of memory.
- After a rotation of the data key everything is in its way: it refused, wrote nothing and said why, in 387 s and, with a
  node killed in the middle, 382 s.
- **The nodes write old history again slowly:** 8,973 new objects in 2,218 s, about two actors a second. At that pace
  100,000 actors that nobody uses take some 14 hours, and then the time for which old history is kept. The app is
  served meanwhile. An actor that is in use is written again by the node that holds it.
- The nodes made about 1.8 million requests in all, among them 479,000 PUTs and 353,000 LISTs.

## What it does not say

- **The first `seal` and `wide` ran with a build that had a fault.** After a `state seal` that was cut in the middle, a node
  that starts could take the word of another that served nothing itself. Neither cell comes into that state. The rule
  was built anew, and `half` is the cell for it.
- **No release has the file that ran.** It is a build of the commit in the gates with the constant changed that
  lets an app be encrypted. The published file needs a run of its own.
- **What came after the build that ran last** changes no way in which a node or a command treats an app: the constant that
  lets an app be encrypted, for everybody and named for 0.22, the help, the pages and tests.
- A first start, at 21:56, ended before the load began, by a fault of the script that starts it. Nothing was written but
  the deployment, which was deleted. The gates, the binary and the scripts that they name were the same.
- The reading looks at the objects that are there. This bucket keeps no old versions; one that does still has what was in
  the clear before.
