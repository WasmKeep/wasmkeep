# A trial of the kill test with an encrypted app: what it is, and what stops it

Written and committed before it ran. **It is a trial of the scripts, and no gate of a release.** No
release encrypts an app's state yet ([ADR 0051](../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md)).
What passes here says that the scripts start, guard, collect, judge and clean up on three servers with
a real bucket. The cells that count have gates of their own, committed before they run.

## What runs

- A build of commit `9b5b67692f6e98c3c49e222d75a86f0409ed459f` with one difference, made in an
  export of it and committed nowhere: the constant that lets an app be encrypted is on, and names the
  build's own minor version as its release. SHA-256 of the `wasmkeep`:
  `bc22a88534e3479006ff6bca73a806dc19c93ceb79f2bbcd6c641d942b87e303`. **No release has this file.**
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in one region, one node each, mutual TLS between the nodes,
  and OVHcloud Object Storage in that region, on new prefixes of a bucket for tests. The machines also run
  another small service, which is not touched and has another bucket.
- A secrets key made for this run alone, deleted after it.

| Script | SHA-256 |
| --- | --- |
| `sealing.py` | `96deb965ae53fe8ac8122cd3f3070e054df25880dd3332cdbce63e66c82ba991` |
| `sealing_check.py` | `cc08dba1fca2cda3571eeaed7fb8cec378cb2026ce23a2a985d89fd56694f6da` |
| `scan.py` | `4d3b9afc35378a001fa11379d745c7388518c972f80422065deac06e97a3841b` |

## The cell: `wide`, small

A new app is encrypted while it is empty. 300 actors are made, each with one durable write. Then
`state seal --finish`, `state rotate-key`, and twice `state rotate-key --finish`, which must refuse, the second
time with one node killed 150 s after it began. Three minutes later the nodes stop, and
`cluster verify --deep` looks at the bucket. About 15 minutes.

**It passes if** `sealing_check.py wide --actors 300` says so:

1. `--finish` and the rotation end with 0; both of the later `--finish` are refused, and say that nothing was
   written and why.
2. No node stops by itself, refuses the app, keeps an actor closed, or panics.
3. `cluster verify --deep` ends with 0.
4. **Afterwards nothing is left:** no unit, process, user, folder or firewall rule of the test on a server, no
   object under its prefixes.

Times are reported and judged by nobody: 300 actors say nothing about 100,000.

**Everything stops** if one of the other service's two pages does not answer for 30 s, its process changes, a disk is
80 % full, a machine has less than 1,000 MB of memory left for 30 s or less than 5 % of its CPU idle over
5 minutes.
