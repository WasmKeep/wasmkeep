# Unreleased

[All versions](../../CHANGELOG.md)

### Fixed

- **A `repair` soon after the hold leaves no range of a sharded map without a server** (shards built with the Rust SDK
  of 0.20). A repair can have a shard cancel a change and serve its range again. If the call that makes the change in
  the map was still on its way, it arrived afterwards, and the map named a shard that does not serve the range. No row was lost,
  and it took a repair less than 31 s after the hold. The keeper now has the map refuse that change first; while the
  directory does not answer, the range stays closed.
  - **What to do:** build the shards' class, which is the keeper's too, with this version and deploy it (or this version's
    `sharded-kv.wasm`). A map where it has happened says `unnamed` and `aside` in `check`
    ([what to do then](../deploy/backup-and-restore.md#with-the-rust-classes-of-019)).
- **A big room in Rust that broadcasts only what is durable (`handler::init(true)`) did so only until its actor
  hibernated, moved or restarted;** since 0.6.0. From then on it broadcast first and saved behind, as a room without
  that setting. If a node died just then, clients could have seen a message that is in no history afterwards, and its
  number was given again in a new epoch.
  - **Who is concerned:** a room class in Rust that calls `handler::init(true)`. The default is `false`, and
    TypeScript's `confirm: true` was right.
  - **What to do:** build the room's class again with this version, and deploy it. A new server alone does not mend it.
  - If you call `handler::pusher_class`, `pusher::handler::room_class` or `idle_period` in `on_init`, call them in each
    event instead: they have the same limit.
- **`deploy --recreate` warns of nodes that had the deleted app and are of an older version than the new app takes.**
  Such a node does not serve the app again until it is upgraded; until now it was kept out without a word.
