# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- **TypeScript actors on QuickJS need about half the CPU when they read lists.** A to-do
  list of 50 items took 639 µs in place of 1,321, and a text of 200 KB 2.9 ms in place of
  30. Build your component again with this SDK to get it.
- **A TypeScript actor on QuickJS takes about 40 % less memory once it is in use:** a
  counter 549 KB in place of 952, and it no longer grows with each request. A request
  held itself, so the engine could not free it at once.
- **Each request costs less CPU, in every language:** 18 to 21 % less for a counter in
  Rust, 7 to 19 % for a chat. A node remembers an actor's alarm in place of reading it
  after each event, and keeps a statement that comes again prepared.
- **Long workflows replay with less work.** A finished step no longer asks the node for the
  time, in Rust and TypeScript, and many short stretches of guest code share one reading
  of the CPU clock.
- **A request to an actor that is already awake takes about half the memory** on its way
  through the node.
- **The chat examples have their `LIMIT` in the text** of the query. SQLite prepares a
  query with `LIMIT ?` again each time.

### Fixed

- **An answer that broke off could pass for a whole one.** When an actor or a front was
  stopped in the middle of its answer (a trap, or its CPU or time limit), a client saw a
  `200` that ended normally, and another actor's call gave it the part as the whole. Now
  the connection breaks off, and the call fails. Answers with a `Content-Length` were
  always seen as cut short by clients.
- **A request that came just as a node stopped was told "it may have run", though it had
  not.** It now gets `503`, so a client can send it again.
- **`wasmkeep new`: the TypeScript projects install without a security advisory** in one of
  their build tools.
- **Half an emoji stopped a TypeScript actor on QuickJS.** Cutting a text can leave one
  half of a character. Bound to SQL or sent to a socket, it ended the event with a `500`.
  It is now stored and sent as `�`, as on StarlingMonkey.
