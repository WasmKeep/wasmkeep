# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **Four more example apps, in TypeScript:** a [booking
  page](../../examples/booking), a [contact form](../../examples/contact-form),
  a [live poll](../../examples/live-poll) and [short
  links](../../examples/short-links). Each has a page and tests.

### Changed

- **`actor accept-loss` without a terminal needs `--yes`.** Before, in a script,
  a pipe or `ssh host wasmkeep ...`, it gave the writes up at once and without a
  question. Now it shows them, gives up nothing and exits with 1. Add `--yes` to
  a script that runs it.
- **A restore without `--run` does not take an undo run.** After
  `backup restore --in-place`, the latest run of the archive is the backup of
  the state that was replaced. `backup restore` and `actor restore --from` took
  it without a word, and put that state back. They now refuse and name it: give
  `--run` with the ID that you want.
- **`backup restore` into another place refuses if the app has code or secrets
  there.** It replaced them, and an abort then deleted them. Give
  `--deploy keep`, or `--in-place --deploy backup`, which makes a backup of them
  first. If only secrets are there, deploy the app first.

### Fixed

- **`backup create` could tell you to delete a good file.** It did so when the
  data key of an encrypted file was there, but the secrets key that you gave did
  not open it. It now asks for the right secrets key.
- **`backup restore --abort` before anything was copied deletes nothing.** It
  deleted the code and the secrets that the app had there before.
- **`backup prune --keep-runs N` keeps N backups that can be restored.** Runs
  with failed actors counted too, so the good ones could be removed. The newest
  N runs are still kept as well, whatever they hold.
- **An undo run that lacks some actors can be restored after the restore is
  done,** with `--force`. It was refused for good, although `--force` had made
  it. The command names the actors that are missing.
- **`backup restore` says which secrets key the restored secrets need,** unless
  you gave that key.
- **A workflow's `start` or `cancel` whose answer cannot be read is a `call`
  error, no longer `refused`.** `refused` says that nothing was done, and here it
  was. The same in every SDK. A `status` that cannot be read stays `refused`.
- **Messages that named the wrong thing, or nothing:**
  - `access` in an app's table of a node file is refused where it stands, with
    where the rule belongs. The node never started with it, and the error named
    a flag.
  - `serve --project` warns that `encrypt = true` and `[jobs]` have no effect
    without a bucket.
  - `serve --usage-ping` warns when it has no effect: a node file with several
    apps or hostnames.
  - `actor restore` of an actor of which nothing is left says how to bring it
    back from a backup.
  - "nothing to deploy" names `[assets]` too.
  - The `409` of an upload link says that the same file is being uploaded. It is
    the file that counts, not the link.
  - The help of `wasmkeep_admission_refused_total` says that a call between
    actors may have run in part.
- **SQL that a component runs while its instance is made could spill over into
  the actor's next event.** It concerns components that use the database in a
  start function, before `on-init` and before any request; most have none. If
  that code left a transaction open, the first event ran inside it, and so did
  the node when it noted which deploy the actor had run. When the transaction
  was then rolled back, that note was lost, and a node still on an older deploy
  could run the actor: older code, on data that the newer deploy had written.
  The first event also had only what that code had left of its 2 s of SQL. Now
  such a transaction is rolled back as soon as the instance is made, and the
  event has a budget of its own. The same goes for a start that fails.
- **A request forwarded to a node that refused the connection could wait 30 s
  and then get `504`.** It happened, rarely, when the connection ended at the
  very moment the request was handed to it. The caller now gets `503` with
  `Retry-After` after about a second: the request was never sent, so it is safe
  to send again. Calls between actors and WebSocket upgrades are sent again by
  the node itself.
- **The test kit could not start an app with static files:** it stopped at a
  question that nobody could answer. It also never killed the node at a save of
  an actor whose name has a character other than `a-z`, `0-9`, `-`, `_` and
  `.`, such as `booking/room-1:2027-03-12`, and the test failed.
- **Every file that a node creates in its data directory is private to its user
  from its creation:** `0600`, and `0700` for a directory, whatever the umask.
  Before, where a `--data-dir` existed and was open to other accounts, they could
  read the databases in it. Files that are there already keep their rights: if
  others could open yours, stop the node and run `chmod -R go-rwx` on it once. A
  backup job that reads that directory must run as the node's user or as root.
