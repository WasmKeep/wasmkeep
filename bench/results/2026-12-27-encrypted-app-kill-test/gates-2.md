# The kill test with an encrypted app, once more: the gates

Written and committed before the first of these cells ran, and not changed after. The [first two cells](gates.md) ran
with a build in which a node that starts could take the wrong word for how the app stands. That rule was built anew;
so `seal` runs once more, and before it a cell for that rule alone.

## What runs

- A build of commit `c724e6351a8763ca0dbbb655b304c1012ccbd8bc` with the one difference that [the first gates](gates.md) name: the constant
  that lets an app be encrypted is on, for the build's own minor version. SHA-256 of the `wasmkeep`:
  `21dd3587d32f531832c32b9327f76e5754fd1fae39f22bfc0bc35a2a6435f980`. No release has this file.
- The same three servers, bucket and limits, a new prefix and a new secrets key for each cell.

| Script | SHA-256 |
| --- | --- |
| `half.py` | `57dc59da005a3b45a0eca0a9c41b8d9abe04cee784df45436635a62a887c8f47` |
| `orders.py` | `aeea9f9f66878920afc90c7926e12e6274b992e6d3a4679b12e56020a2e97da7` |
| `sealing.py` | `2efd93628b02e49b50869ea2f5b25287f924d2db12859b8704c8e37ba3ec62b6` |
| `sealing_check.py` | `188a1bb128d04798bd3dd0b92de355d417f0e90f6c842ce37ecac6f8109f07ac` |
| `scan.py` | `2251fa5984e4af2979864cfd22ca4bcb2efec765adfbb3fdba8d0b4b34eafa54` |

## Cell `half`, about 20 min

An app of 33 actors in three classes, each asked for a write 0.5 times a second all the while. The cell writes into the
bucket by itself what an attacker or an old copy would, under its own prefix alone.

1. `state seal` is held as soon as the app's upgrade floor says that the app is about to be encrypted, and killed before
   its line says so. Then every node is stopped and started, on its old disk. Half a minute later the command runs again.
2. The older line is put back beside nodes that saw the later one, and one node is started again beside it. Then the
   right line comes back.
3. A request that `map check` made of the nodes is put back 11 minutes later, as it was, with the marker that has them look.

**It passes if** `half.py DIR` says so, each line exactly:

- in 1 each node says `half-way`, no write is acknowledged for 30 s, the command ends with 0, and the app is served again;
  no object of the history that the bucket dates after the line that says `sealed` is in the clear;
- in 2 each node says `went-back`, the one that started too; no write is acknowledged; with the right line the app is
  served again, and still nothing in the clear is dated after the line;
- in 3 each node answers that the request was put back, and none makes the call;
- every acknowledged write is there once in the bucket after the stop, `cluster verify --deep` ends with 0, no node stops
  by itself, none panics.

**It is void** if the command was not cut between the two, or if the request was not made the first time or not answered
the second.

## Cell `seal`, about 1 h 10, once `half` has passed

As in [the first gates](gates.md), line for line, `sealing_check.py seal --deaths 9`. It took 59 minutes the first time.

## What stops everything

As in the first gates.
