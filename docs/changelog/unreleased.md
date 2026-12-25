# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **An expiry of 0 ms expires a key at once in Go, D and MoonBit too,** as in the other SDKs; it was
  dropped, and the key then never expired. In Go, `kv.PutOptions.TTLMs` is a pointer now: write
  `kv.TTL(60_000)`, or nothing for a key that stays.
- **An integer read by a query that failed is not 0 in C and D any more:** `wk_query_int` and
  `queryInt` end the event, also when there is no row. `wk_try_query_int` and `tryQueryInt` are new and
  return false for both; use them where a row can be missing. In Zig, `queryInt` gives `error.Sql`
  without a row, where it gave 0.
- **An actor without a hook for WebSockets refuses the connection in TypeScript, Python, C and Zig,**
  with close code 1008. Such a connection stayed open, and nothing ever answered on it. An actor
  that only sends needs an open hook that accepts.

### Added

### Changed

### Fixed
