# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **An expiry of 0 ms expires a key at once in Go, D and MoonBit too,** as in the other SDKs; it was
  dropped, and the key then never expired. In Go, `kv.PutOptions.TTLMs` is a pointer now: write
  `kv.TTL(60_000)`, or nothing for a key that stays.

### Added

### Changed

### Fixed
