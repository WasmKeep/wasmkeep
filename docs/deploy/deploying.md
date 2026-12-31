# Deploying a new version

`wasmkeep deploy` puts a version of your app in the bucket. The nodes switch to
it within seconds, and nothing stops. Without a bucket,
[copy the files](single-node.md#7-updating) instead.

## Deploy your app

From the directory of your [`wasmkeep.toml`](../reference/project-file.md):

```bash
wasmkeep deploy --bucket s3://my-bucket/prod
```

It builds the app, checks every component, lists the changes, then uploads. It
ends with `acme/shop: version V is current (deploy N)`. If a component is
broken, nothing changes.

**The new version is exactly the file.** A class, front, configuration or access
rule that the file no longer has is removed. The actors' data stays.

- Nodes look for a new version every 3 seconds. Each actor switches at its next
  event. A new version of a class runs its `init` once in each actor.
- If nothing changed, it says `nothing changed` and keeps the version.
- A node can start before the first deploy. It logs
  `waiting for the first deploy of TENANT/APP`, and does not listen until then.
- To build in one place and deploy in another, see
  [Deploy from GitHub Actions](from-github.md).

## Go back to the version before

```bash
wasmkeep deploy --bucket s3://my-bucket/prod --rollback
```

It brings back the code, front, access rules and configuration of the version
before. It does not change your actors' data or your secrets.

- You can go back up to five versions, one at a time. `deploy` removes older
  ones an hour after they were last in use (`--version-retention-secs`, 3600 by
  default).
- If the rollback would open a class to more people, it is refused. Add
  `--allow-reopen` to accept that.
- **If the command warns that it could not write the change marker, do not run
  it again.** The change is made, and nodes see it within a minute. A second
  rollback would go back one more version. Check with `wasmkeep cluster status`.

## Deploy without a project file

```bash
wasmkeep deploy --app acme/shop --bucket s3://my-bucket/prod \
  --actor counter=counter.wasm --actor chat=chat_room.wasm \
  --access chat=existing --config chat=chat.env
```

With flags, a deploy changes what you name and keeps the rest:

| Flag | What it does |
| --- | --- |
| `--actor CLASS=PATH` | The classes. If you give one, give all: the others are removed. If you give none, all are kept |
| `--access CLASS=MODE` | Who can call the class. `CLASS=open` removes the rule |
| `--config CLASS=FILE` | Its configuration. `CLASS=` removes it |
| `--requires CLASS=NAME,NAME` | [Values it must have](#stop-a-class-that-misses-a-value). `CLASS=` removes them |
| `--front PATH`, `--no-front` | Set or remove the front |
| `--front-config FILE`, `--front-requires NAMES` | The same for the front. `''` removes them |
| `--assets DIR`, `--no-assets` | Set or remove the static files |

**A class that you add with flags is `open` unless you give `--access`.** With a
project file it is `internal`. Beside a project file these flags are refused,
unless you add `--no-project`.

Names of a new app use `a-z`, `0-9` and `-`, start with a letter, and have at
most 64 characters. Several apps can share a bucket: each has its own actors,
even with the same class and name.

## Access rules and configuration

They are part of the version: each node applies them together with the code
([who can reach your actors](single-node.md#who-can-reach-your-actors)).

- **Configuration is stored in the clear.** Keep passwords and API keys in
  [secrets](#secrets-in-the-bucket). `deploy` warns about names such as `TOKEN`
  or `PASSWORD`, and about URLs with a password.
- If the same name is in several places, the node's `--env` wins, then the
  secrets, then the configuration.
- Names that start with `WASMKEEP_HOST_` are reserved.
- If you rename a class, its rule does not follow. `deploy` warns when that
  leaves the new one open.
- A class that becomes `internal` closes its open WebSockets at their next
  message (code 1008).
- `serve --access` is refused with `--app`: rules come from deploys.
- If you use [sharded maps](../protocols/sharded-maps.md): a deploy that drops a
  map from `WASMKEEP_SHARD_HOLD` is refused, unless you add
  `--lift-hold CLASS/MAP`.

If a node cannot apply a version, it keeps the version before and reports not
ready.

## Deploying the front

The front is your app's code for every path outside `/actor/`
([concepts](../build/concepts.md#the-front)). It is deployed with the classes,
from `[front]` in the project file or with `--front site.wasm`.

- **The front does not protect `/actor/` paths.** Access rules do. `deploy`
  prints each class that stays open:
  `class cart: open, reachable at /actor/cart/<name>, past the front`.
- `deploy` starts the front once, without any values, to test it. A front that
  fails there, or that is really an actor, is refused.
- If the front fails later, its requests get 500. Deploy a fixed one, or roll
  back.
- Without a front, its paths answer 404.
- **Removing the front keeps its secrets.** A later front can read them.
  `deploy` prints the commands to remove them.
- To give a value on one node only, use `serve --front-env FILE`.

Without `--app`, `wasmkeep serve site.wasm --actor cart=cart.wasm ...` reads the
front from a file on each node, once at start.

## Deploying static assets

Use [`[assets]`](../build/static-assets.md) in the project file. With flags:

| Flag | What it does |
| --- | --- |
| `--assets DIR` | Replace the files. Without it, they are kept |
| `--no-assets` | Remove them |
| `--assets-not-found`, `--assets-front-first`, `--assets-immutable` | As in the project file. They need `--assets` |
| `--assets-verify` | Read every file back and repair damaged ones |
| `--yes` | Do not ask before a changed deploy |

`html-extension`, `headers` and `redirects` work once every node is upgraded and
you ran `wasmkeep cluster upgrade finalize`. Then deploy the files again.

To remove old versions and unused files at another time than a deploy:

```bash
wasmkeep assets collect --app acme/shop --bucket s3://my-bucket/prod
```

## Secrets in the bucket

Secrets are sealed with a key that only your nodes have. You can change one
without a deploy or a restart.

**1. Make a key.** Give the same file to every node, with mode 0600.

```bash
wasmkeep secrets new-key --out secrets.key
```

**Keep a copy of this key in a safe place, away from the bucket and from your
backups.** If you lose it, you must set every secret again. **If the app is
[encrypted](encrypting-an-app.md), you lose all its data for good.**

**2. Start every node with it:**

```bash
wasmkeep serve ... --app acme/shop --secrets-key secrets.key
```

Once an app has secrets, a node without the key does not start.

**3. Set and list secrets.** The value comes from a file or a pipe, never from
the command line. One newline at the end is removed.

```bash
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop --key secrets.key \
  --class hub ADMIN_TOKEN < token.txt
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop --key secrets.key \
  --front SESSION_KEY < session.txt
wasmkeep secrets list --bucket s3://my-bucket/prod --app acme/shop --key secrets.key   # names only
```

Nodes see a change within a few seconds. Remove one with
`secrets unset --class CLASS NAME...` or `--front NAME...`.

To set several as one change, use `set --file FILE`. Each entry is
`<class> <name> <length>`, a newline, the value and a newline. The front's class
is `_front`.

### Stop a class that misses a value

List the names under `requires` in the project file, or use
`--requires hub=ADMIN_TOKEN,WEBHOOK_URL`. While one is not set, the class
answers 503, its alarms wait, and the node's log says which name is missing. An
empty value counts as set.

### Move secrets from `--env` files

1. Give every node the key.
2. Set each name with `secrets set`.
3. Remove the names from the `--env` files, and restart one node at a time.

### When a node cannot open the secrets

It answers 503 with `Retry-After`, gives its actors to a node that can, and
reports not ready. `cluster status` shows it as drained. Give it the right key
file and restart it. If the bucket has lost the new secrets, the node goes on
with the ones before for 30 seconds first.

- **After you restore the bucket from a backup, restart the nodes.** Otherwise
  they refuse the older secrets.
- **Never delete `secrets/current` in the bucket.** A node that restarts would
  run without the secrets. Use `secrets unset`.
- `secrets set`, `unset` and `reset` are refused while a live node runs with
  `--no-secrets`, because that node would miss the values. `--force` goes on
  anyway.

## Change the secrets key

Do this if the key leaked, or from time to time. **If the app is encrypted, the
old key and the new key both open its data during the change. Do not delete
either file until you are done.**

1. Make a new key, and **save a copy of it at once**.
2. Give every node the new key too, with a second `--secrets-key new.key`.
   Restart one node at a time.
3. Seal everything with the new key. `--all` in place of `--app` does every app:

   ```bash
   wasmkeep secrets rotate-key --bucket s3://my-bucket/prod --app acme/shop \
     --key old.key --new-key new.key --nodes-have-new-key
   ```

   A node without the new key answers 503 from here on.
4. If the app encrypts its files, or you ran `state seal --files --links-only`,
   wait an hour. Links to files that are already out still need the old key.
5. Remove the old key from the nodes, one at a time.
6. Delete what the old key sealed:

   ```bash
   wasmkeep secrets rotate-key --bucket s3://my-bucket/prod --app acme/shop \
     --new-key new.key --finish
   ```

   If it ends with an error, something is left. Run it again later: a few
   objects wait up to an hour.

Rules:

- **During the change, give other commands both keys.** `secrets set` and
  `unset` take `--key` twice. The first one seals: if that is the new key, add
  `--nodes-have-new-key`. `state rotate-key` takes `--secrets-key` twice, and is
  refused with one.
- **Keep the old key as long as you keep a backup from before the change.**
  Nothing else opens that backup.
- **If the key leaked, change the secrets themselves too:** new API keys, new
  passwords. Who had the old key may have read them.
- Use the same version of `wasmkeep` for all steps, the one that your nodes run.
  Another version can miss a data key and say that you do not need the old key.
- With versioning on the bucket, deleted objects stay as old versions until a
  rule removes them.

### When `--finish` keeps refusing

The message names the object. **Keep the old key until `--finish` succeeds.**

| Why | What to do |
| --- | --- |
| A data key is sealed only with the old key | Run step 3 again. If a command makes new ones meanwhile, use `--finish --key old.key` |
| A data key was started and never finished | Wait 15 minutes, then run `--finish` again |
| A certificate that the nodes ordered is under another key | Add `--key old.key`. If that key is lost, [have others ordered](https.md#when-it-does-not-work) |
| Another `--finish` keeps the other key | You probably gave the wrong file as `--new-key`. See below |
| A data key's copy under the new key is damaged | See below |

**Two `--finish` in opposite directions.** To keep the key that you gave:

1. Make sure that no other `--finish` runs, not even a paused or stuck one. End
   such a process.
2. Run `wasmkeep state status` with the same `--bucket` and `--app`, and
   `--secrets-key` with your key alone. Every data key must open. **If one does
   not, stop.**
3. Delete the one object that the message names, and run `--finish` again.

**A damaged copy.** Run the same command with `--secrets-key old.key`. If the
old copy opens, delete the damaged object that the message names, and run step 3
again. **If it does not open, delete nothing.**

## If you lost the secrets key

**For an encrypted app, nothing brings its data back.** Look for a copy of the
key first.

For secrets alone, make a new key, give it to every node, and write all the
secrets again. The file has the format of `set --file`:

```bash
wasmkeep secrets reset --bucket s3://my-bucket/prod --app acme/shop \
  --new-key new.key --from FILE --nodes-have-new-key
```

## When the current version is lost

If someone deleted parts of the version from the bucket, deploys and rollbacks
are refused:

```text
acme/shop: the current version, 22efbe932f640932, has lost its manifest: what it was cannot be told. …
```

Your actors and files are not touched, and running nodes go on. **Do not restart
a node before you fix it**: it could not load the version.

**If the manifest is lost,** deploy from the project file:

```bash
wasmkeep deploy --bucket s3://my-bucket/prod --replace-lost-version
```

Without a project file, give everything again: every `--actor`, its `--access`
(also `open`), the front, `--assets`, idle limits, write modes and required
names. Rate limits and connections need a project file.

**If only a configuration is lost,** the message names its class. Give it again:

```bash
wasmkeep deploy --app acme/shop --bucket s3://my-bucket/prod --replace-lost-version \
  --config room=room.env
```

The deploy is refused if you leave out something that the bucket still shows. To
leave it out on purpose, name it: `--without CLASS,_front`. The actors of that
class stay in the bucket. After a lost manifest, you cannot roll back until the
next deploy.
