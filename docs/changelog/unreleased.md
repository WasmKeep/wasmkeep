# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- The CPU and time limits of SQL now also stop a statement in the middle of one long
  step. `DELETE FROM` and `DROP TABLE` of hundreds of megabytes, functions on JSON
  documents of several megabytes, full text indexes of long texts and full text queries of
  thousands of words used to finish past the limit; they now fail with `quota-exceeded`,
  and what they wrote is undone.
- A full text query (fts5) of many words takes far less time: 80,000 words took 4 s, and
  take about 0.1 s.

### Fixed
