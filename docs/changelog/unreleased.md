# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- A backup of an app that goes by its ownership records (below) is in format 4. An older `wasmkeep` cannot read or
  restore it. A backup that an older `wasmkeep` makes of such an app is restored only with `--accept-provisional`.
  Upgrade backup hosts before you finalize ([from 0.27 to 0.28](../cluster-upgrades.md#from-027-to-028)).
- `actor restore` from the live history, asked of such an app by an older `wasmkeep`, is refused. Ask again with this one.

### Added

- **What a read answered stays true after a crash.** A node that died could leave an upload on its way that landed after
  another node had taken the actor and answered. It could then take the answer back, or leave an actor that no node
  opened. The actor's ownership record now says which history is its own, before any of its code runs, and a late upload
  is left out ([how](../protocols/hand-over.md#which-history-is-the-actors), [ADR 0068](../adr/0068-which-history-is-an-actors.md)).
  It costs one write to the bucket at the first wake after a crash. It begins for an app that is finalized at 0.28 and
  records heads. A read that answers with a plain write that is not uploaded yet can be taken back as before.
  New metrics count the [anchors, late uploads and unproven actors](../monitoring.md#metrics).

- Backup, export, history, feed and `cluster verify` read the same record. They say whether an actor's history is
  [certified or provisional](../deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is), and leave late uploads out.

- `wasmkeep app format --enable` [switches an app while it runs](../cluster-upgrades.md#the-recorded-head-ownership-format).
  It closed the app for more than 40 s before. A new app records heads from the first on, and so does one that `backup restore` brings back.

- [Deploy from GitHub Actions](../deploy/from-github.md) with the bucket key in the deploy step alone.
  `wasmkeep deploy --confined` keeps the files under the project directory. `--json` gives the result and request id.

- Replicated apps report [local copies not in use](../monitoring.md#local-copies-not-in-use), their size and age, and the cost of counting them. The report removes nothing.

### Changed

- `actor accept-loss` keeps the last state that the bucket had confirmed, and the actor's record says whose writes were
  given up ([accepting a loss](../protocols/witnesses.md#accepting-a-loss)).

- After `backup restore` of a whole app, [idle expiry](../cluster-operations.md#idle-expiry) counts from the restore. An actor that nobody called
  stayed for good before.

### Fixed

- A node no longer warns that its clock is off when it is not. The bucket's dates tell a clock to about half a second, so
  two right ones could be measured a second apart, and the warning began there. It now begins at 1.5 s, in the log, in
  `wasmkeep cluster status` and in the alert `WasmKeepClockOff`: [take the new rule](../../deploy/prometheus/alerts.yml)
  if you copied ours. Two nodes are safe [up to 7 s apart](../protocols/leases.md#a-clock-that-is-off).

- [A Redis cluster binding](../connect-redis.md) no longer opens connections all the time after a burst of calls to one
  primary, when opening one takes longer than a call, as with TLS to a server some way off (#662). The calls to a primary
  now wait for the connection that is being opened to it. Where this went on, calls are several times as fast.
