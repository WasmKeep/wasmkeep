# One server (VPS)

WasmKeep on one Linux machine, behind a reverse proxy that terminates TLS,
run by systemd. This is the right setup for most projects: one node serves
thousands of requests per second (see [benchmarks](../benchmarks.md)). It needs
no bucket. **Decide before there is data that matters**: a bucket gives
continuous off-machine copies, and the data of a server without one does not move
into it ([step 5](#5-start-with-a-bucket)).

This page serves the project of [your first hour](../tutorials/first-actor.md),
`my-team/hits`. Your own `wasmkeep.toml` takes its place.

> **Alpha.** Fine for side projects and staging; keep a backup of any
> data you care about.

## 1. Install the binary

Each [release on GitHub](https://github.com/WasmKeep/wasmkeep/releases)
carries, for x86_64 and aarch64 Linux (glibc 2.28 or newer: RHEL 8,
Debian 10, Ubuntu 20.04 and later), a tarball with the binary, its
third-party notices and its CycloneDX SBOM. Beside them are one archive of
components that are built already (classes for apps in every language, and
counters to try) and the C and Zig SDKs. `SHA256SUMS` names every file, and it
is what is signed, in `SHA256SUMS.sigstore.json`. CI builds and signs
(`.github/workflows/release.yml`); no key is involved, the signature's
certificate names the workflow and the tag. To check a download with cosign 3
(the version that signs), here for `v0.30.0`:

```bash
f=wasmkeep-0.30.0-x86_64-unknown-linux-gnu.tar.gz
for file in "$f" SHA256SUMS SHA256SUMS.sigstore.json; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v0.30.0/$file"
done
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v0.30.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS &&
  grep "  $f\$" SHA256SUMS | sha256sum -c - &&
  tar xzf "$f" && cd "${f%.tar.gz}" && sudo install -m 755 wasmkeep /usr/local/bin/wasmkeep
```

The first `OK` says who made `SHA256SUMS`, the second that your file is the one it
names. Any other file of the release is checked the same way.

Or build on the server, or on a machine with the same OS and CPU
architecture:

```bash
git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep
cargo build --release -p wasmkeep-cli
sudo install -m 755 target/release/wasmkeep /usr/local/bin/wasmkeep
```

Then a system user and its directories:

```bash
sudo useradd --system --home-dir /var/lib/wasmkeep --shell /usr/sbin/nologin wasmkeep
sudo install -d /var/lib/wasmkeep/app
sudo install -d -m 0700 -o wasmkeep -g wasmkeep /var/lib/wasmkeep/data /var/lib/wasmkeep/cache
```

The data directory holds every actor's database: keep it readable by the
service alone, as the unit's `UMask=0077` does for what the service
creates. `serve` creates a missing `--data-dir` with mode 0700 and warns at
start when an existing one is open to other accounts; it never changes the
mode of a directory that exists. The cache directory holds native code the
server runs: it loads from it only while the directory and its files belong
to the service's user and no one else can write to them.

## 2. Copy the project

The server needs `wasmkeep.toml` and the files it names: each `component`, each
`config`, the `[assets]` directory. It builds nothing, so build on your machine
(`wasmkeep dev` does). In Rust:

<!-- test: pack-rust -->
```bash
tar czf hits.tar.gz wasmkeep.toml counter/target/wasm32-wasip2/release/counter.wasm
```

In TypeScript:

<!-- test: pack-typescript -->
```bash
tar czf hits.tar.gz wasmkeep.toml counter.wasm
```

Then unpack it on the server:

```bash
scp hits.tar.gz server:
ssh -t server sudo tar xzf hits.tar.gz -C /var/lib/wasmkeep/app --no-same-owner
```

The files are root's: the service reads its code and cannot change it.

Values that must stay out of `wasmkeep.toml` (API keys, webhook URLs: see
[Configuration and secrets](../concepts.md#configuration-and-secrets)) go in
a file only the service can read, and cannot rewrite: root's (`0640`,
group `wasmkeep`). The server refuses a file other users can open, a file
its group can write, and a file its group can read while the service's user
owns it (that one is `0600`):

```bash
sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep
sudo install -m 640 -o root -g wasmkeep /dev/null /etc/wasmkeep/counter.env
sudoedit /etc/wasmkeep/counter.env       # NAME=value lines
```

Give it to a class with `--env counter=/etc/wasmkeep/counter.env`, to the front
with `--front-env FILE`. `.env.local` is for `wasmkeep dev`: the server never
reads it. A class or a front whose `requires` names a value that is missing
answers 503 until you give it and restart, as a deployed one does.

## 3. Run it with systemd

`/etc/systemd/system/wasmkeep.service`:

```ini
[Unit]
Description=WasmKeep
After=network-online.target
Wants=network-online.target

[Service]
User=wasmkeep
Group=wasmkeep
ExecStart=/usr/local/bin/wasmkeep serve \
  --project /var/lib/wasmkeep/app \
  --data-dir /var/lib/wasmkeep/data \
  --cache-dir /var/lib/wasmkeep/cache \
  --listen 127.0.0.1:8080
Environment=RUST_LOG=info
Restart=on-failure
# Files the service creates (databases, scratch copies, cache) are its own.
UMask=0077
# SIGTERM: in-flight requests get up to 10 s, then actors finish their
# queued events (up to 10 s more) and, with a bucket, hand over. Give it room.
TimeoutStopSec=35
LimitNOFILE=65536
# Hardening. Do not add MemoryDenyWriteExecute (Wasmtime maps compiled code
# executable) or a LimitAS (the instance pool reserves a lot of virtual
# address space up front; it is not resident memory).
NoNewPrivileges=yes
# No capabilities: listen on a port above 1024 (behind the proxy below).
CapabilityBoundingSet=
# The file system read-only but for the data and cache directories.
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ReadWritePaths=/var/lib/wasmkeep/data /var/lib/wasmkeep/cache
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectKernelLogs=yes
ProtectControlGroups=yes
ProtectClock=yes
ProtectHostname=yes
RestrictNamespaces=yes
RestrictRealtime=yes
RestrictSUIDSGID=yes
LockPersonality=yes
# IPv4 and IPv6 for clients, peers and the bucket; Unix sockets for the
# journal and name resolution.
RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6
SystemCallArchitectures=native
SystemCallFilter=@system-service

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now wasmkeep
journalctl -u wasmkeep -f          # logs; RUST_LOG=debug for more
curl localhost:8080/_wasmkeep/health   # ok
curl localhost:8080/_wasmkeep/ready    # ready (see docs/monitoring.md)
curl localhost:8080/actor/counter/hello
```

The first start compiles each component and caches the result in
`--cache-dir`, and so does a node that takes a new version over while it
runs; later starts take a fraction of a second. What is cached
there runs as native code, so the server loads it only while the directory
and the file belong to its user and no one else can write to them;
otherwise it compiles again, and logs at start the command that fixes the
directory.

The hardening lines leave the service able to write its data and cache
directories only, with no capabilities and the system calls of an
ordinary service. Both directories must exist before the start (as
created above). If you move `--data-dir` or `--cache-dir`, change
`ReadWritePaths` with it; to listen on port 80 or 443 yourself, without
the proxy ([HTTPS without a proxy](https.md)), add
`AmbientCapabilities=CAP_NET_BIND_SERVICE` and the same capability to
`CapabilityBoundingSet`. `systemd-analyze security wasmkeep`
shows what the unit still allows.

### What the file means here

`serve --project` runs the app as a deployed version runs: its front, its rules,
its configuration, its `requires`, its `[limits]`. A class without `access` is
`internal`: no request from outside reaches it. The app has its own name on
disk, `state/<tenant>/<app>/`, so do not change `tenant` and `name` later. What
is different without a bucket:

| In `wasmkeep.toml` | Without a bucket |
| --- | --- |
| `expire-after-idle` | The start is refused: no idle actor would be deleted. Delete old data in the class, on an alarm |
| `writes = "peer-held"` | The start is refused: there is no second node to hold a write |
| `writes = "batched"`, `apart-from`, `spread` | They change nothing on one node, and the log says so once |
| `[assets]` | Served from the directory, without compressed variants |
| `[connections]` | Each URL comes from `--connection NAME=FILE` |
| `build`, `watch`, `[dev]` | Not used: they are for `wasmkeep dev` and `wasmkeep deploy` |

`wasmkeep secrets` and `wasmkeep deploy` need a bucket. A key that WasmKeep does
not know stops the start, as everywhere.

## 4. Put a reverse proxy in front

WasmKeep speaks plain HTTP/1.1 and listens on localhost by default. Let a
reverse proxy handle TLS and public traffic. (With a bucket, or a certificate
of your own, the node can [serve HTTPS itself](https.md).) With
[Caddy](https://caddyserver.com) (automatic HTTPS, WebSockets included):

```caddyfile
actors.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

With nginx, WebSockets need the upgrade headers:

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_read_timeout 1h;   # idle WebSockets
}
```

Every actor of an `open` class is reachable by anyone who knows its address, and
a request to a new name creates that actor. Put authentication in your actors, or in the
proxy. In an actor: give the class a token with `--env`, and compare the
`Authorization` header with it in `fetch` without stopping at the first
differing byte (Watch's hub does this, `examples/watch/hub`). Calls between
actors carry `x-wasmkeep-caller: <tenant>/<class>/<name>` (calls from the
stateless component, the app's front, carry `<tenant>/_front/main`), which
the host sets and strips from outside requests, so an actor can accept some
changes only from another class.

Classes whose actors only other actors should create (a per-user actor
created at sign-up, a worker the scheduler starts) take `access = "existing"`
in `wasmkeep.toml`: a request for an unknown name answers 404 and creates
nothing, so no one can fill the disk one name at a time. `internal`, the default,
keeps a class away from outside requests entirely.

Actors' outbound HTTP reaches public addresses only, and not this
machine's own, even public: a service closed only by the provider's
firewall would answer them. With the proxy above on this machine, that
includes the app's own public URL. If they must call a
service on this machine or your private network, allow it explicitly, as
narrowly as you can: `--allow-outbound 10.0.5.20` (repeatable; ranges like
`10.0.5.0/24` work too). Never allow `169.254.169.254`: on a cloud VM it
hands out the machine's credentials. If that service's HTTPS certificate
comes from a private CA, add `--outbound-ca /etc/wasmkeep/internal-ca.pem`.
Ports other protocols use (mail on 25, 465 and 587, SSH, FTP and the rest
of the list browsers block) are refused too; `--allow-outbound-port 587`
opens one, for a mail relay your actors call over HTTP.

## 5. Start with a bucket

For a new app, or one whose data you can leave behind: **with a bucket the app begins
empty**, whatever it holds without one. A command that moves the data of a server into a
bucket is not there yet.

A snapshot (step 6) is as old as its last run. With an S3-compatible bucket
(AWS S3, Cloudflare R2, MinIO: [what it must do](buckets.md)), the node uploads
each event's writes, a durable write is answered once it is in the bucket, and a
lost disk is restored from it. The app is then a deployed one: no copy, no
restart for a new version, and online backups. It is a one-node cluster.

From the project's directory, with the bucket's `AWS_*` variables set:

```bash
wasmkeep deploy --bucket s3://my-bucket/wasmkeep
```

In the unit, put these lines in the place of `--project`:

```text
  --app my-team/hits --bucket s3://my-bucket/wasmkeep \
  --node-id vps-1 --advertise http://127.0.0.1:8080 \
  --cluster-listen 127.0.0.1:7443 --cluster-advertise https://127.0.0.1:7443 \
```

**If `--data-dir` holds data from `--project`, the start is refused**, names the directory
and changes nothing in it. Put `--project` back to go on with that data, or give the app
a data directory of its own (made as in step 1, and added to `ReadWritePaths`), where it
begins empty. The same holds for every app that was served
without a cluster, by a component or `--actor` alone, or with `--app` and no
`--node-id`.

With `--node-id`, a start also checks its node id in the bucket before it
listens, for up to 15 s: all of it the first time or after a crash, and
after a complete clean stop it need not wait. If the stop was incomplete,
it waits until the last lease write is 15 s old
([why](../cluster.md#flags)).

The last two flags give the node a cluster listener on loopback: nodes
talk to each other over mutual TLS, and a node in a cluster refuses to
start without one (or without `--cluster-plaintext accept`). Alone, it
carries nothing; when a second server joins, move it to an address the
other nodes reach.

Then give the unit the bucket credentials (better: from an
`EnvironmentFile=` readable only by root):

```ini
Environment=AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=auto
Environment=AWS_ENDPOINT=https://<account>.r2.cloudflarestorage.com
```

Secrets can then live in the bucket too, sealed
([Secrets in the bucket](../cluster-deploying.md#secrets-in-the-bucket)), and the
node needs their key. The key file is `0600` and owned by the service's
user, or root's as an env file is (`0640`). If `/etc/wasmkeep` is not there yet
([step 2](#2-copy-the-project) makes it, and `install.sh --server` does not), make it first:

```bash
sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep
sudo wasmkeep secrets new-key --out /etc/wasmkeep/secrets.key
sudo chown wasmkeep:wasmkeep /etc/wasmkeep/secrets.key   # stays 0600
```

Add `--secrets-key /etc/wasmkeep/secrets.key` to `ExecStart`, and keep a copy
of the key off the machine: without it the sealed secrets in the bucket
cannot be opened.

The bucket is then the only copy that survives the machine, and it needs
a backup of its own:
[Back up and restore a cluster's bucket](backup-and-restore.md).

[Try a change on a copy](backup-and-restore.md#try-a-change-on-a-copy) with outbound calls and alarms off.

Use `exec-durable` for writes that must survive the machine. Growing to
more servers later means starting them on the same bucket, with
`--advertise` set to an address the others can reach
([three nodes](three-nodes.md)).

## 6. Take snapshots

Without a bucket, this is your backup. Each actor is one SQLite file:
`<data-dir>/state/<tenant>/<app>/actors/<class>/<name>.db`. Its newest writes can
be in a second file beside it, so a plain `cp` of a live database can lose them
or give a corrupt copy. SQLite's online backup is safe while the server runs.
Install the `sqlite3` command, and save this as `/usr/local/bin/wasmkeep-snapshot`:

<!-- test: snapshot -->
```bash
#!/usr/bin/env bash
# wasmkeep-snapshot DATA_DIR TO
set -euo pipefail
umask 077
fail() { echo "wasmkeep-snapshot: $*" >&2; exit 1; }
to=$(realpath -m "$2")
cd "$1"
list=$(mktemp -d)
trap 'rm -rf "$list"' EXIT
databases() { find state -type f -name '*.db' -print0 | sort -z; }
databases > "$list/before"
[ -s "$list/before" ] || fail "no database under $PWD/state"
[ ! -e "$to" ] || fail "$to exists already"
mkdir "$to.partial" || fail "need a fresh $to.partial"
count=0
while IFS= read -r -d '' db; do
  dest=$to.partial/$db
  mkdir -p "${dest%/*}"
  sqlite3 -readonly -bail "$db" ".backup '$dest'" || fail "cannot copy $db"
  [ "$(sqlite3 -readonly -bail "$dest" 'PRAGMA integrity_check')" = ok ] || fail "bad copy of $db"
  count=$((count + 1))
  [[ $db == state/*/*/blobs/*/index.db ]] || continue

  # A replacement gets a new id. Copy only bodies named by the saved index.
  sqlite3 -readonly -bail -list -separator '|' "$dest" 'SELECT file, size FROM files' > "$list/files"
  dir=${db%index.db}f
  mkdir -p "$to.partial/$dir"
  while IFS='|' read -r id size; do
    [[ $id =~ ^[0-9a-f]{16}$ && $size =~ ^[0-9]+$ ]] || fail "bad file row in $db"
    cp "$dir/$id" "$to.partial/$dir/$id" || fail "cannot copy $dir/$id referenced by $db"
    [ "$(stat -c %s "$to.partial/$dir/$id")" = "$size" ] || fail "wrong size for $dir/$id"
  done < "$list/files"
done < "$list/before"
# No loose bodies, unfinished uploads or live SQLite journals.
find state -type f ! -path 'state/*/*/blobs/*' ! -name '*.db' ! -name '*.db-*' \
  -exec cp --parents -t "$to.partial" {} +
databases > "$list/after"
cmp -s "$list/before" "$list/after" || fail "database list changed during the copy"
mv -T "$to.partial" "$to"
echo "$count databases copied to $to"
```

Each actor database and each [file index](../files.md) has its own snapshot
time. The script copies exactly the bodies named by each saved index and checks
their sizes. Files added to that index later belong to the next snapshot.
If a replacement removes a body before it can be copied, or a second scan
finds a different set of databases, the script fails and publishes no `TO`.
Use a fresh destination outside the data directory for each try. A failed
copy can leave `TO.partial`.

**Stop the service for a single point in time** across actors and files,
or if repeated changes prevent a copy. A live copy can capture a database
and its file index at different times. Run the script as the service's user,
from a timer or cron, then send the copy to another machine.

```bash
sudo chmod 755 /usr/local/bin/wasmkeep-snapshot
sudo install -d -m 700 -o wasmkeep -g wasmkeep /var/backups/wasmkeep
sudo -u wasmkeep wasmkeep-snapshot /var/lib/wasmkeep/data "/var/backups/wasmkeep/$(date +%F-%H%M)"
```

To restore a snapshot, stop the service,
put the old state aside, copy the snapshot's in its place, and start:

```bash
sudo systemctl stop wasmkeep
sudo mv /var/lib/wasmkeep/data/state /var/lib/wasmkeep/data/state.before
sudo cp -a /var/backups/wasmkeep/2027-01-31-0300/state /var/lib/wasmkeep/data/
sudo systemctl start wasmkeep
```

Try it once before you need it, on another machine: any `wasmkeep serve --project`
on a data directory that holds only this `state` serves the copy. Start it with
`--no-alarms`, so that it does not send what the real one sends.

With a bucket, use [online archives](backup-and-restore.md#online-archives) and
not this: a node that has a bucket follows the bucket, not its disk.

## 7. Updating

- **Your app, without a bucket**: copy the new files over the old ones and
  `sudo systemctl restart wasmkeep`. Clients get your proxy's 502 until the
  service listens again, and open WebSockets close; clients reconnect. A new
  version of a class runs its `init` once in each actor, before the actor's next
  request, so a migration happens actor by actor.
- **Your app, with a bucket**: `wasmkeep deploy`, and nothing stops: the node
  switches to the new version within seconds, actor by actor
  ([Deploying](../cluster-deploying.md#deploying)).
- **New WasmKeep binary**: install it and restart. Open WebSockets are
  closed; clients reconnect.

## Sizing

Memory is spent on *resident* actors only: about 250 KB each for a Rust
actor and 740 KB for a TypeScript one on QuickJS, the default engine (see
[benchmarks](../benchmarks.md));
hibernated actors (idle for 30 s) cost nothing but disk. These figures
assume transparent huge pages off, which `wasmkeep serve` arranges for
itself ([monitoring](../monitoring.md#memory)); with
`--transparent-huge-pages system` on a kernel set to `always`, expect
about twice the memory. At most
`--max-instances` actors (1,000 by default) are resident at once; raise it
if more are active within the idle timeout, and budget the memory. CPU
scales with request rate.

## Without a project file

`wasmkeep serve --actor counter=counter.wasm` serves a component with no
`wasmkeep.toml`. It is a quick way to try one. It has three limits: a class is
open to everyone unless you add `--access counter=internal`; the data is under
`default/default`, not under an app's name; and an online backup of
`default/default` cannot be restored. Give an app you keep a project file.
