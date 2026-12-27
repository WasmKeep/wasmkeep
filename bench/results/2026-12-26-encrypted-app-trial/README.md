# A trial of the kill test with an encrypted app

On 2026-12-26, on three servers and a real bucket: the small cell of [the gates](gates.md), which were
committed before it. **It passed ([verdict](verdict.txt)), and it is no gate of a release.** No release
encrypts an app's state yet; what ran is a build of a branch, named in the gates by its SHA-256.

- 300 actors of an encrypted app were made. `state seal --finish` read all of their history, 857 objects,
  and ended after 129 s: 120 s of that is the wait for what a node may still be sending.
- After a rotation of the data key the same command refused, twice, after 152 and 147 s, wrote nothing, and
  said why. In the second one a node was killed with SIGKILL.
- `cluster verify --deep` found nothing wrong. No node stopped by itself or refused the app.
- Afterwards nothing of it was left on the servers, nor in the bucket.

**What it does not say:** how long any of this takes for many actors. The nodes had written all 300 again
before they were first counted, so there is no rate either. Nor was a write acknowledged under load and
looked for: that is for the cells that count.
