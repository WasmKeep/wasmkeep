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
- **A repeated header reads as its first value in TypeScript and Python too.** The `headers` record of
  a request or of an actor's answer had the last one, and that of `http.fetch` had them joined with
  commas (TypeScript) or the last (Python). `headers` is deprecated: `fields` finds a name in any case
  and has every value (`getAll`, `get_all`).
- **A timeout or a limit of 0 for a request out is the default in Rust, TypeScript and Python too:** 10 s
  and 16 MiB. A timeout of 0 failed every request, and a limit of 0 kept nothing of the body in Rust and
  TypeScript: ask for 1 byte where only the status counts.

### Added

- Python (`sockets.try_send`), C, Zig, D (the last error's kind) and MoonBit (`try_send`) say why a
  WebSocket message was not queued: the connection is gone, or its client reads too slowly.

### Changed

### Fixed

- A Zig handler that returned an error sent its name to the caller and logged nothing. The answer is
  `actor error`, as in the other SDKs, and the error is in the log.
- A `content-type` added as a header in C, Zig and D is the response's only one; it was sent beside
  the default.
- One response header that is not valid is left out alone, and logged, in every SDK. In C and Zig all
  headers were lost with it, and in TypeScript and Python the request ended with a `500` after its
  writes.
