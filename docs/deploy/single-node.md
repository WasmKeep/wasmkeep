# One server

Put your app on one Linux server, with HTTPS and a backup. One server is enough
for most projects: it answers thousands of requests per second
([benchmarks](../about/benchmarks.md)). You do not need a bucket.

You need:

- a server with systemd, x86_64 or aarch64, glibc 2.28 or newer (Debian 10,
  Ubuntu 20.04, RHEL 8 or later), and `sudo`;
- a domain name that points to it, with ports 80 and 443 open;
- an app with a `wasmkeep.toml`. The examples use `my-team/hits` from
  [your first actor](../start/first-actor.md).

> **WasmKeep is alpha.** It is fine for side projects and staging. Keep a backup
> of any data you care about.

**Decide now if you want a bucket.** A bucket copies each write off the machine.
There is no command yet that moves the data of a server without a bucket into
one. If you want it, do [step 5](#5-start-with-a-bucket) before you have data
that matters.

## 1. Install the binary

On the server, as yourself:

```bash
v=0.31.0
curl -fsSL "https://raw.githubusercontent.com/WasmKeep/wasmkeep/v$v/scripts/install.sh" |
  sh -s -- --server --version "$v"
```

It shows its steps and asks before it changes anything. It installs the binary,
a system user `wasmkeep`, the directories and the systemd unit of step 3. It
starts nothing. To do this by hand, see
[Install by hand](#install-by-hand-and-check-the-signature).

## 2. Copy the project

The server builds nothing. Build on your machine (`wasmkeep dev` does it), then
pack `wasmkeep.toml` and every file it names: each `component`, each `config`
and the `[assets]` directory.

In Rust:

<!-- test: pack-rust -->
```bash
tar czf hits.tar.gz wasmkeep.toml counter/target/wasm32-wasip2/release/counter.wasm
```

In TypeScript:

<!-- test: pack-typescript -->
```bash
tar czf hits.tar.gz wasmkeep.toml counter.wasm
```

Send it to the server and unpack it. The files belong to root, so the service
can read its code but not change it.

```bash
scp hits.tar.gz server:
ssh -t server sudo tar xzf hits.tar.gz -C /var/lib/wasmkeep/app --no-same-owner
```

Does your app need API keys or other secrets? Add
[its secrets](#give-the-app-its-secrets) before you start it.

## 3. Run it with systemd

```bash
sudo systemctl enable --now wasmkeep
journalctl -u wasmkeep -f              # the logs
curl localhost:8080/_wasmkeep/ready    # ready
curl localhost:8080/actor/counter/hello
```

The first start compiles your code. Later starts take a fraction of a second.

This is the unit that the installer wrote to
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

If you change it, run `sudo systemctl daemon-reload` and restart the service. If
you move `--data-dir` or `--cache-dir`, change `ReadWritePaths` too. Both
directories must exist before the start.

## 4. Put a reverse proxy in front

The node listens on localhost, in plain HTTP. A proxy adds HTTPS.
[Caddy](https://caddyserver.com) gets and renews the certificate by itself, and
passes WebSockets. Install it, and write this in its `Caddyfile` with your
domain:

```caddyfile
actors.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

Reload Caddy, then try it from your machine:

```bash
curl https://actors.example.com/actor/counter/hello
```

Your app is online. **Anyone who knows the address of an actor of an `open`
class can call it, and a request to a new name creates an actor.** See
[who can reach your actors](#who-can-reach-your-actors).

Without a bucket, go to [step 6](#6-take-snapshots) for your backup.

With nginx, WebSockets need the upgrade headers:

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-For $remote_addr;   # replace, never append
    proxy_read_timeout 1h;   # idle WebSockets
    client_max_body_size 16m;   # as WasmKeep; the default is 1m
}
```

The node can also [serve HTTPS itself](https.md).

## 5. Start with a bucket

This step is optional. With an S3-compatible bucket
([what it must do](buckets.md)):

- each write goes to the bucket, and a lost disk is restored from it;
- a new version of your app needs no copy and no restart;
- you can make backups while the app runs.

**The app begins empty with a bucket.** Data that it stored without one stays in
the old data directory, and the app does not see it.

1. From the project's directory, with the bucket's `AWS_*` variables set
   ([by provider](buckets.md#connection-settings-by-provider)):

   ```bash
   wasmkeep deploy --bucket s3://my-bucket/wasmkeep
   ```

2. In the unit, replace the `--project` line with these:

   ```text
     --app my-team/hits --bucket s3://my-bucket/wasmkeep \
     --node-id vps-1 --advertise http://127.0.0.1:8080 \
     --cluster-listen 127.0.0.1:7443 --cluster-advertise https://127.0.0.1:7443 \
   ```

   The last line is for talking to other nodes. A node with a bucket does not
   start without it.

3. Give the unit the bucket's credentials, from an `EnvironmentFile=` that only
   root can read. The file has these lines:

   ```bash
   AWS_ACCESS_KEY_ID=...
   AWS_SECRET_ACCESS_KEY=...
   AWS_REGION=auto
   AWS_ENDPOINT=https://<account>.r2.cloudflarestorage.com
   ```

4. Reload systemd and restart. The first start waits about 15 seconds, to be
   sure that no other node uses the same id
   ([why](../operate/cluster.md#flags)).

**If `--data-dir` holds data from a start without a bucket, the node refuses to
start.** It names the directory and changes nothing in it. Either put
`--project` back to go on with that data, or give the app a new, empty data
directory. Make it as in
[Install by hand](#install-by-hand-and-check-the-signature) and add it to
`ReadWritePaths`.

With a bucket:

- Use `exec-durable` for writes that must survive the loss of the machine
  ([what saved means](../build/what-saved-means.md)).
- The bucket is now the only copy off the machine.
  [Back it up](../operate/backup-and-restore.md).
- You can keep [secrets in the bucket](deploying.md#secrets-in-the-bucket). The
  key file is `/etc/wasmkeep/secrets.key`, given with `--secrets-key`. **Keep a
  copy of that key off the machine: without it, nobody can open the sealed
  secrets.**

  ```bash
  sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep
  sudo wasmkeep secrets new-key --out /etc/wasmkeep/secrets.key
  sudo chown wasmkeep:wasmkeep /etc/wasmkeep/secrets.key   # stays 0600
  ```

- To add servers later, first replace `127.0.0.1` with this server's private
  address in `--listen`, `--advertise`, `--cluster-listen` and
  `--cluster-advertise`, and in your proxy. Then follow
  [three nodes](three-nodes.md).

## 6. Take snapshots

This is your backup without a bucket. With a bucket, use
[online archives](../operate/backup-and-restore.md#back-up-every-night) instead:
the node follows the bucket, not its disk.

**Do not copy the databases with `cp` while the server runs.** The copy can miss
the last writes or be damaged. This script uses SQLite's online backup, which is
safe. Install the `sqlite3` command, and save this as
`/usr/local/bin/wasmkeep-snapshot`:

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

```bash
sudo chmod 755 /usr/local/bin/wasmkeep-snapshot
sudo install -d -m 700 -o wasmkeep -g wasmkeep /var/backups/wasmkeep
sudo -u wasmkeep wasmkeep-snapshot /var/lib/wasmkeep/data "/var/backups/wasmkeep/$(date +%F-%H%M)"
```

Run the last command from cron or a timer, as the user `wasmkeep`. Then **send
each copy to another machine**: a copy on the same disk is lost with it.

- Give a new destination each time, outside the data directory.
- Each actor is copied at its own moment, and so are its
  [files](../build/files.md). For one moment across the whole app, stop the
  service first.
- If files change too much during the copy, the script fails and leaves no copy
  under that name. Try again, or stop the service first. A failed copy can leave
  `TO.partial`, which you can delete.

**To restore a snapshot,** stop the service, set the old data aside and copy the
snapshot in:

```bash
sudo systemctl stop wasmkeep
sudo mv /var/lib/wasmkeep/data/state /var/lib/wasmkeep/data/state.before
sudo cp -a /var/backups/wasmkeep/2027-01-31-0300/state /var/lib/wasmkeep/data/
sudo systemctl start wasmkeep
```

Try a restore once before you need it, on another machine. Put the `state`
folder alone in a new data directory, and start `wasmkeep serve --project` on it
with `--no-alarms`. Without that flag, the copy sends what the real app sends.

## 7. Updating

| What | How | What clients see |
| --- | --- | --- |
| Your app, without a bucket | Copy the new files as in step 2, delete those that the app no longer has (an old asset stays public), then `sudo systemctl restart wasmkeep` | A 502 from the proxy until the node listens again. WebSockets close and reconnect |
| Your app, with a bucket | `wasmkeep deploy` ([more](deploying.md)) | Nothing stops |
| WasmKeep | Read [Upgrading](../operate/upgrading.md), run the installer of the new version, restart | As the first row |

A new version of a class runs its `init` once in each actor, before the actor's
next request.

## Give the app its secrets

Put API keys and other secrets in a file, not in `wasmkeep.toml`
([more](../build/concepts.md#configuration-and-secrets)). Each line is
`NAME=value`.

```bash
sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep
sudo install -m 640 -o root -g wasmkeep /dev/null /etc/wasmkeep/counter.env
sudoedit /etc/wasmkeep/counter.env
```

Add `--env counter=/etc/wasmkeep/counter.env` to the unit for a class, or
`--front-env FILE` for the front.

- The server refuses a file that other users can open or that its group can
  write. A file owned by the service's own user must be `0600`.
- `.env.local` is only for `wasmkeep dev`. The server never reads it.
- If a name in `requires` has no value, the class or the front answers 503 until
  you give it and restart.

## Who can reach your actors

Set `access` for each class in `wasmkeep.toml`:

| `access` | Who can call it from outside |
| --- | --- |
| `internal` (the default) | Nobody. Only the front and other actors |
| `existing` | Anyone, but only actors that exist. An unknown name gets 404 and creates nothing |
| `open` | Anyone. A new name creates an actor |

For `open` and `existing` classes, check who is calling, in the actor or in the
proxy. In an actor, give the class a token with `--env` and compare it with the
`Authorization` header. Compare in constant time, as the hub of
[`examples/watch`](../../examples/watch) does.

A call from another actor carries `x-wasmkeep-caller: <tenant>/<class>/<name>`.
A call from the front carries `<tenant>/_front/main`. The host sets this header
and removes it from outside requests, so you can trust it.

**Calls that your actors make** reach public addresses only. They do not reach
this machine, not even through its public address or your app's own URL. To open
more:

| Flag | What it opens |
| --- | --- |
| `--allow-outbound 10.0.5.20` | One private address, or a range such as `10.0.5.0/24`. You can repeat it |
| `--outbound-ca /etc/wasmkeep/internal-ca.pem` | A service whose certificate comes from a private authority |
| `--allow-outbound-port 587` | A port that browsers block, such as mail (25, 465, 587), SSH or FTP |

**Never allow `169.254.169.254`.** On a cloud server it gives out the machine's
credentials.

## Project file settings without a bucket

`serve --project` runs the app as a deploy does: its front, access rules,
configuration, `requires` and `[limits]`. These keys are different:

| In `wasmkeep.toml` | Without a bucket |
| --- | --- |
| `expire-after-idle` | The start is refused: no idle actor would be deleted. Delete old data in the class, on an alarm |
| `writes = "peer-held"` | The start is refused: there is no second node to hold a write |
| `writes = "batched"` or `"gated"`, `apart-from`, `spread` | No effect on one node. The log says so once |
| `encrypt`, `[jobs]` | No effect: the disk is not encrypted, and no scheduled job runs |
| `[assets]` | Served from the directory, without compressed variants |
| `[connections]` | Give each URL with `--connection NAME=FILE` |
| `build`, `watch`, `[dev]` | Not used |

**Do not change `tenant` or `name` later.** The data is stored under them, in
`state/<tenant>/<app>/`. `wasmkeep secrets` and `wasmkeep deploy` need a bucket.
A key that WasmKeep does not know stops the start.

## Memory

Only actors in memory cost memory: about 250 KB for one in Rust, 740 KB for one
in TypeScript ([benchmarks](../about/benchmarks.md)). An actor that is idle for
30 seconds leaves memory and costs only disk. At most 1,000 actors are in memory
at once. Raise `--max-instances` if more are active together, and check that the
server has the memory. With `--transparent-huge-pages system` on a kernel set to
`always`, expect about twice as much ([why](../operate/monitoring.md#memory)).

## Install by hand, and check the signature

Each [release](https://github.com/WasmKeep/wasmkeep/releases) has the binary for
x86_64 and aarch64 Linux. Its `SHA256SUMS` file is signed by the release
workflow. To check who built your download, you need cosign 3:

```bash
f=wasmkeep-0.31.0-x86_64-unknown-linux-gnu.tar.gz
for file in "$f" SHA256SUMS SHA256SUMS.sigstore.json; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v0.31.0/$file"
done
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v0.31.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS &&
  grep "  $f\$" SHA256SUMS | sha256sum -c - &&
  tar xzf "$f" && cd "${f%.tar.gz}" && sudo install -m 755 wasmkeep /usr/local/bin/wasmkeep
```

The first `OK` says who made `SHA256SUMS`. The second says that your file is the
one it names. You can check every other file of the release the same way.

Or build from source, on the server or on a machine with the same system and
processor:

```bash
git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep
cargo build --release -p wasmkeep-cli
sudo install -m 755 target/release/wasmkeep /usr/local/bin/wasmkeep
```

Then make the user and the directories, and save the unit of
[step 3](#3-run-it-with-systemd) yourself:

```bash
sudo useradd --system --home-dir /var/lib/wasmkeep --shell /usr/sbin/nologin wasmkeep
sudo install -d /var/lib/wasmkeep/app
sudo install -d -m 0700 -o wasmkeep -g wasmkeep /var/lib/wasmkeep/data /var/lib/wasmkeep/cache
sudo systemctl daemon-reload
```

Keep the data and cache directories private to the service. The data directory
holds every actor's database. The cache holds native code that the server runs:
if others can write there, the server does not use it, compiles again at each
start, and logs the command that fixes it.

## Without a project file

`wasmkeep serve --actor counter=counter.wasm` runs one component, to try it.
Every class is then open unless you add `--access counter=internal`. The data is
stored under `default/default`, and an online backup of that app cannot be
restored. Use a project file for an app you keep.
