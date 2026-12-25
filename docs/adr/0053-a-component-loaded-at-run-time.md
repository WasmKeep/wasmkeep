# 0053. A component loaded at run time

- Status: proposed (2026-12-10). **Not built.** The full design, with its interfaces,
  failure cases and tests, is in Git, in this file at the tag `v0.19.0`. Read it before
  you build.
- Milestone: none. See "After that" in the [roadmap](../../ROADMAP.md#after-that).
- Follows: [ADR 0008](0008-deploy-and-rolling-upgrades.md) (deploys),
  [ADR 0023](0023-the-front.md) (budgets of a front),
  [ADR 0038](0038-several-apps-per-process.md) (shares between apps),
  [ADR 0043](0043-rolling-upgrades.md) (gates),
  [ADR 0048](0048-wasi-0-3-beside-0-2.md) (two worlds, the opt-in) and
  [ADR 0052](0052-asynchronous-variants-of-wasmkeep-actor.md)

## Context

Every component that a node runs came through a deploy. That fits code that the app's
authors wrote. It does not fit code that is chosen while the app runs: a customer's plugin,
a user's script, a tool that a model wrote for one conversation.

Such an app has three bad choices today. It can deploy each plugin as a class: every
customer's change is then an operator's deploy, compiled on every node. It can run an
interpreter in its own component, which is slow, and gives the plugin all that the actor has.
Or it can run the plugin elsewhere, outside the sandbox.

## The proposal

- **An actor, or the front, loads a component during its event,** through a new package,
  `wasmkeep:load`. The loaded component exports one function: bytes in, bytes out. It has no
  address, database, alarm or socket.
- **The caller hands over the bytes.** The host stores nothing in the bucket. `load-known`
  gives a component by its digest if this process compiled it for this app before.
- **It gets a subset of its caller's rights.** The caller grants origins for outbound HTTP and
  names of configuration values. Both go through the caller's own checks. Never the caller's
  database, its files, calls to other actors, connectors, or loading another component. An
  import outside the set is refused at load, by name.
- **It is charged to the caller's event.** It runs in a store of its own, so that a trap cannot
  reach the caller. The caller keeps 5 ms of CPU to answer. All loaded instances of an event share
  one allowance of memory (64 MiB), and at most 4 live at once.
- **It ends with the event.** No instance is kept: that would be state outside the database.
- **Compiling happens in a child process,** with limits on memory and time. Slots and rates bound
  how often. The results have a cache of their own, so that plugins never push out a deployed
  class.
- **Off by default, by node.** The operator allows it, since the compiler can then be reached by
  whatever the app accepts. A capability word, `load`, and the upgrade floor gate the deploy.
- **If an advisory comes,** a patch release answers `disabled`, and does not unlink the package. The
  app stays ready, and takes its error path.

## Alternatives

- **Each plugin a class,** or an interpreter in the guest: see the context. The interpreter stays the
  answer for small scripts.
- **Composing components when the app is deployed.** Useful for a known set of plugins, and planned
  separately. But changing one is a deploy, 10,000 customers need 10,000 classes, and a composed plugin
  has all the rights of its class.
- **A store of plugins in the bucket.** A new family of keys, with its own writer, collection, backup and
  gate, for bytes that the app keeps already.
- **Instances kept between events.** Lost at a sleep, a move or a restart without anybody's choice, and a
  slot held while the actor sleeps.
- **Compiling in the node's process.** Nothing bounds one compile's memory there, and an abort takes every
  app of the node with it.
- **The plugin in the caller's store.** One limit and one trap for both.
- **Granting the database, or calls.** A database has one writer. A plugin that calls as its caller can do
  what nobody granted it.
- **On by default.** Every app would expose the compiler without the operator's choice.

## Consequences, if built

- An app can run code that it did not write, in the sandbox that it already uses, with less than its own
  rights.
- No new format in the bucket.
- The compiler becomes a surface of attack: limited, opt-in and with a switch, but not removed.
- Plugins keep no state between events. The caller keeps it for them.

## Open

- A caller value of the plugin's own, and with it calls to actors.
- A database for each plugin, kept by the host.
- Streamed input and output, and a `run` that does not block.
- Whether a faster compiler is used, at the cost of slower code.
- Whether the caller's CPU meter can be charged directly, and on which platforms a child process can be
  limited: the first things to try.
