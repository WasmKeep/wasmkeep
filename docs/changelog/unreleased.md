# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **An alarm of an actor that cannot start keeps its pauses, and runs soon after the deploy that mends the class**
  (#1127). When an alarm came due for an actor whose `on-init` fails, a node on a bucket tried it thousands of times a
  second for some seconds, with a warning each time. It then waited up to five minutes, even once another deploy had
  mended the class. Now it is tried after 1 s, then with pauses that double up to 5 minutes, and within about a second
  of the node's next deploy or change of a secret. No alarm was lost.
  - **Who is concerned:** an app on a bucket with a version whose `on-init` returned an error or trapped, for actors with
    an alarm; a big room that went from the ready classes back to those in TypeScript, and forward again. An alarm of a
    class whose required value was missing also waited up to five minutes after the value was set.
  - **What to do:** nothing but the update.
