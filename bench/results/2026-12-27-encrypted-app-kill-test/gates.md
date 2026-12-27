# The kill test with an encrypted app: the gates

Written and committed before the first cell ran, and not changed after. No release encrypts an app's state
yet ([ADR 0051](../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md)): these cells are among
what must pass before one does.

## What runs

- A build of commit `d2cb9494c66651253bdd8d20c16fcfba6807e1be` with one difference, made in an export of
  it and committed nowhere: the constant that lets an app be encrypted is on, and names the build's own
  minor version as its release. SHA-256 of the `wasmkeep`:
  `742de9699ee0b243f065ed6a11783b7ce8be692b3ae669c39403a099f9415370`. **No release has this file:** the
  one that will be published needs a run of its own.
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in one region, one node each with 2.5 CPUs and 3 GB, mutual TLS
  between the nodes, and OVHcloud Object Storage in that region, on new prefixes of a bucket for tests. The
  machines also run another small service, which is not touched and has another bucket.
- A secrets key made for each cell alone and deleted after it.

| Script | SHA-256 |
| --- | --- |
| `sealing.py` | `2efd93628b02e49b50869ea2f5b25287f924d2db12859b8704c8e37ba3ec62b6` |
| `sealing_check.py` | `188a1bb128d04798bd3dd0b92de355d417f0e90f6c842ce37ecac6f8109f07ac` |
| `scan.py` | `2251fa5984e4af2979864cfd22ca4bcb2efec765adfbb3fdba8d0b4b34eafa54` |

## Cell `seal`, about 2 h 15

One app, 33 actors in three classes (strict, batched, `peer-held`), each asked for a write 0.5 times a second
all the while. It is converted by `state seal`, its data key rotated, single actors and then the whole app
restored, and in the end a backup of it is restored into another prefix, where only a copy of the secrets key
is at hand. A node is killed with SIGKILL nine times, one of them in the middle of each of `state seal`,
`state seal --finish`, `state rotate-key` and `state rotate-key --finish`.

**It passes if** `sealing_check.py seal --deaths 9` says so, each line exactly:

1. Every acknowledged write is there once, with the number it was acknowledged with: from the bucket at once
   (but `peer-held`), through each node, from the bucket after the stop, and in the app restored elsewhere.
2. The writes that a restore gave up are gone, and no others.
3. Every write is acknowledged within 120 s of its first attempt, but while the whole app is restored.
4. At the end one more write through each node to each actor is acknowledged.
5. Each command ends with 0. The `--finish` that comes too early is refused and writes nothing.
6. The app takes encrypted objects only, under data key 1 alone, and `state status --history` finds nothing in
   the clear, nothing under data key 0, nothing unreadable and nothing missing. The copy elsewhere has drawn
   a data key of its own.
7. A reading of every object that is then in the prefixes finds none in the clear, no word of the load, and
   not the secrets key.
8. `cluster verify --deep` ends with 0, here and elsewhere.
9. No node stops by itself, refuses the app, keeps an actor closed, or panics. No restore replays more
   than 128 segments.

**It is void,** and run again at most once with both listed, if the reading of before the conversion found
nothing in the clear, a node did not die while its command ran, fewer than nine died, a restore of one
actor gave up fewer than three writes, or the guard or the driver cut it short.

## Cell `wide`, about 1 h 30, once `seal` has passed

A new app is encrypted while it is empty; then 100,000 actors are made, each with one write.
`state seal --finish` reads all of their history and ends: that time is what the cell is for. Then
`state rotate-key`, and twice `state rotate-key --finish`, which must refuse, the second time with a node killed in
the middle. For half an hour it is counted how many actors the nodes write again; they are not waited for.

**It passes if** `sealing_check.py wide --actors 100000` says so: `--finish` and the rotation end with 0; both of
the later `--finish` are refused, write nothing and say why; `cluster verify --deep --sample 1000` ends with 0; and
line 9 above. Times and memory are reported and judged by nobody. **It is void** with fewer than 100,000 actors.

## What stops everything

One of the other service's two pages does not answer for 30 s, its process changes, a disk is 80 % full, a machine
has less than 1,000 MB of memory left for 30 s or less than 5 % of its CPU idle over 5 minutes. After each cell nothing
is left: no unit, process, user, folder or firewall rule of the test on a server, and no object under its prefixes.
