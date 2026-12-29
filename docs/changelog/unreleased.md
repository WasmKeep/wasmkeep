# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- [Deploy from GitHub Actions](../deploy/from-github.md) with the bucket key in the deploy step alone.
  `wasmkeep deploy --confined` keeps the files under the project directory. `--json` gives the result and request id.

- Replicated apps report [local copies not in use](../monitoring.md#local-copies-not-in-use), their size and age, and the cost of counting them. The report removes nothing.

### Changed

### Fixed

- A node no longer warns that its clock is off when it is not. The bucket's dates tell a clock to about half a second, so
  two right ones could be measured a second apart, and the warning began there. It now begins at 1.5 s, in the log, in
  `wasmkeep cluster status` and in the alert `WasmKeepClockOff`: [take the new rule](../../deploy/prometheus/alerts.yml)
  if you copied ours. Two nodes are safe [up to 7 s apart](../protocols/leases.md#a-clock-that-is-off).

- [A Redis cluster binding](../connect-redis.md) no longer opens connections all the time after a burst of calls to one
  primary, when opening one takes longer than a call, as with TLS to a server some way off (#662). The calls to a primary
  now wait for the connection that is being opened to it. Where this went on, calls are several times as fast.
