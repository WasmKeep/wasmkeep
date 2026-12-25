# One server (VPS)

WasmKeep on one Linux machine, behind a reverse proxy that terminates TLS,
run by systemd. This is the right setup for most projects: one node serves
thousands of requests per second (see [benchmarks](../benchmarks.md)), and
adding a bucket gives it continuous off-machine backups.

> **Pre-alpha.** Fine for side projects and staging; keep a backup of any
> data you care about.

## 1. Install the binary

Each [release on GitHub](https://github.com/WasmKeep/wasmkeep/releases)
carries, for x86_64 and aarch64 Linux (glibc 2.28 or newer: RHEL 8,
Debian 10, Ubuntu 20.04 and later), a tarball with the binary and its
third-party notices, a CycloneDX SBOM, `SHA256SUMS`, and a Sigstore bundle
for each file. CI builds and signs them (`.github/workflows/release.yml`);
no key is involved, the signature's certificate names the workflow and
the tag. The example components (`counter.wasm`, the same counter in
TypeScript, Python, Go, C and Zig as `counter-<lang>.wasm`, and the others)
are attached too, with `THIRD_PARTY_NOTICES-components.txt`, the notices of
the libraries and language runtimes compiled into them, and the C and Zig
SDKs as archives; each
has its own bundle, checked the same way. To check a download with cosign 3
(the version that signs them), here for `v0.18.7`:

```bash
f=wasmkeep-0.18.7-x86_64-unknown-linux-gnu.tar.gz
for file in "$f" "$f.sigstore.json"; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v0.18.7/$file"
done
cosign verify-blob --bundle "$f.sigstore.json" \
  --certificate-identity https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v0.18.7 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com "$f"
tar xzf "$f" && cd "${f%.tar.gz}" && sudo install -m 755 wasmkeep /usr/local/bin/wasmkeep
```

`SHA256SUMS` lists every file of the release, for tools that check
checksums; it is signed like the rest, so verify its own bundle the same
way before trusting it.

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
sudo install -d -o wasmkeep -g wasmkeep /var/lib/wasmkeep/classes/
sudo install -d -m 0700 -o wasmkeep -g wasmkeep /var/lib/wasmkeep/data /var/lib/wasmkeep/cache
```

The data directory holds every actor's database: keep it readable by the
service alone, as the unit's `UMask=0077` does for what the service
creates. `serve` creates a missing `--data-dir` with mode 0700 and warns at
start when an existing one is open to other accounts; it never changes the
mode of a directory that exists. The cache directory holds native code the
server runs: it loads from it only while the directory and its files belong
to the service's user and no one else can write to them. To tighten an
install made before 0.8, see
[Upgrading an existing install to 0.8](#upgrading-an-existing-install-to-08).

Copy your components (built as in each SDK's README) into
`/var/lib/wasmkeep/classes/`. The unit below serves two: the counter, which
a release carries prebuilt (`counter.wasm`, downloaded like the binary),
and a chat room built from [`examples/chat-room`](../../examples/chat-room);
leave the chat lines out to serve the counter alone.

Configuration and secrets for a class (API keys, webhook URLs: see
[Configuration and secrets](../concepts.md#configuration-and-secrets)) go in
a file only the service can read, and cannot rewrite: root's (`0640`,
group `wasmkeep`). The server refuses a file other users can open, a file
its group can write, and a file its group can read while the service's user
owns it (that one is `0600`):

```bash
sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep
sudo install -m 640 -o root -g wasmkeep /dev/null /etc/wasmkeep/chat.env
sudoedit /etc/wasmkeep/chat.env       # NAME=value lines
```

An app that keeps its secrets in the bucket (`--app`, see
[Secrets in the bucket](../cluster-deploying.md#secrets-in-the-bucket)) also needs a
secrets key on the node. The key file is `0600` and owned by the service's
user, or, from 0.18, root's as an env file is (`0640`). Create it once and hand it over:

```bash
sudo wasmkeep secrets new-key --out /etc/wasmkeep/secrets.key
sudo chown wasmkeep:wasmkeep /etc/wasmkeep/secrets.key   # stays 0600
```

and add `--secrets-key /etc/wasmkeep/secrets.key` to `ExecStart`. Keep a copy
of the key off the machine: without it the sealed secrets in the bucket
cannot be opened.

## 2. Run it with systemd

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
  --actor chat=/var/lib/wasmkeep/classes/chat_room.wasm \
  --actor counter=/var/lib/wasmkeep/classes/counter.wasm \
  --data-dir /var/lib/wasmkeep/data \
  --cache-dir /var/lib/wasmkeep/cache \
  --env chat=/etc/wasmkeep/chat.env \
  --listen 127.0.0.1:8080
Environment=RUST_LOG=info
Restart=on-failure
# Files the service creates (databases, scratch copies, cache) are its own.
UMask=0077
# SIGTERM: in-flight requests get up to 10 s, then actors finish their
# queued events (up to 10 s more) and, in a cluster, hand over. Give it room.
TimeoutStopSec=30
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
curl -X POST localhost:8080/actor/counter/hello
```

The first start compiles each component and caches the result in
`--cache-dir`; later starts take a fraction of a second. What is cached
there runs as native code, so the server loads it only while the directory
and the file belong to its user and no one else can write to them;
otherwise it compiles again, and logs at start the command that fixes the
directory.

The hardening lines leave the service able to write its data and cache
directories only, with no capabilities and the system calls of an
ordinary service. Both directories must exist before the start (as
created above). If you move `--data-dir` or `--cache-dir`, change
`ReadWritePaths` with it; to listen on port 80 or 443 yourself, without
the proxy, add `AmbientCapabilities=CAP_NET_BIND_SERVICE` and the same
capability to `CapabilityBoundingSet`. `systemd-analyze security wasmkeep`
shows what the unit still allows. Units written from an earlier version
of this page can take these lines as they are.

## 3. Put a reverse proxy in front

WasmKeep speaks plain HTTP/1.1 and listens on localhost by default. Let a
reverse proxy handle TLS and public traffic. With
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

Every actor is reachable by anyone who knows its address, and a request to
a new name creates that actor. Put authentication in your actors, or in the
proxy. In an actor: give the class a token with `--env`, and compare the
`Authorization` header with it in `fetch` without stopping at the first
differing byte (Watch's hub does this, `examples/watch/hub`). Calls between
actors carry `x-wasmkeep-caller: <tenant>/<class>/<name>` (calls from the
stateless component, the app's front, carry `<tenant>/_front/main`), which
the host sets and strips from outside requests, so an actor can accept some
changes only from another class.

Classes whose actors only other actors should create (a per-user actor
created at sign-up, a worker the scheduler starts) take `--access
CLASS=existing`: a request for an unknown name answers 404 and creates
nothing, so no one can fill the disk one name at a time. `--access
CLASS=internal` keeps a class away from outside requests entirely.

Actors' outbound HTTP reaches public addresses only, and not this
machine's own, even public: a service closed only by the provider's
firewall would answer them. With the proxy below on this machine, that
includes the app's own public URL. If they must call a
service on this machine or your private network, allow it explicitly, as
narrowly as you can: `--allow-outbound 10.0.5.20` (repeatable; ranges like
`10.0.5.0/24` work too). Never allow `169.254.169.254`: on a cloud VM it
hands out the machine's credentials. If that service's HTTPS certificate
comes from a private CA, add `--outbound-ca /etc/wasmkeep/internal-ca.pem`.
Ports other protocols use (mail on 25, 465 and 587, SSH, FTP and the rest
of the list browsers block) are refused too; `--allow-outbound-port 587`
opens one, for a mail relay your actors call over HTTP.

## 4. Back up the data

Each actor is one SQLite file:
`<data-dir>/state/<tenant>/<app>/actors/<class>/<name>.db` (`default/default`
without `--app`; `<data-dir>/actors/<tenant>/...` before 0.4.0). Two ways to
keep copies:

**Continuous, to a bucket (recommended).** Run the node as a one-node
cluster: every event's writes are uploaded to an S3-compatible bucket
(AWS S3, Cloudflare R2, MinIO, anything with conditional writes), and a
lost disk is restored from it on the next request to each actor. Add to
`ExecStart`:

```text
  --node-id vps-1 --advertise http://127.0.0.1:8080 --bucket s3://my-bucket/wasmkeep \
  --cluster-listen 127.0.0.1:7443 --cluster-advertise https://127.0.0.1:7443
```

With `--node-id`, a start also checks its node id in the bucket before it
listens, for up to 15 s: all of it the first time or after a crash, and
after a clean stop only what is left of 15 s since the node stopped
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

The bucket is then the only copy that survives the machine, and it needs
a backup of its own:
[Back up and restore a cluster's bucket](backup-and-restore.md).

Use `exec-durable` for writes that must survive the machine. Growing to
more servers later means starting them on the same bucket, with
`--advertise` set to an address the others can reach
([three nodes](three-nodes.md)).

**Snapshots.** Without a bucket, copy the files with SQLite's online
backup, which is safe while the server runs:

```bash
#!/usr/bin/env bash
set -euo pipefail
cd /var/lib/wasmkeep/data
copied=0
while IFS= read -r -d '' db; do
  [ -e "$db" ] || continue # deleted meanwhile
  mkdir -p "/backup/$(dirname "$db")"
  sqlite3 "$db" ".backup '/backup/$db'"
  copied=$((copied + 1))
done < <(find state -name .deleting -prune -o -name '*.db' -print0)
echo "$copied databases copied"
if [ "$copied" -eq 0 ]; then
  echo "no database under $PWD/state: this is no backup" >&2
  exit 1
fi
```

It ends with an error if it finds no database or cannot copy one: have whatever runs
it tell you. A plain `cp` of a live database can produce a corrupt copy.

## 5. Updating

- **New component version**: replace the `.wasm` and
  `systemctl restart wasmkeep`. Each actor runs `on-init` again on its next
  event, so migrations happen lazily, per actor.
- **No-restart deploys** need a bucket: `wasmkeep deploy --app acme/shop ...`
  uploads a version, and nodes started with `--app acme/shop` switch to it
  within seconds, actor by actor (see [Running a cluster](../cluster-deploying.md#deploying)).
- **New WasmKeep binary**: install it and restart. Open WebSockets are
  closed; clients reconnect.

### Upgrading an existing install to 0.8

0.8.0 refuses files and directories that
other accounts can reach. An install made from an earlier version of this
page needs these once, before the first start of the new binary (the
service stopped):

```bash
# data and cache: the service's alone
sudo chown -R wasmkeep:wasmkeep /var/lib/wasmkeep/data /var/lib/wasmkeep/cache
sudo chmod 700 /var/lib/wasmkeep/data /var/lib/wasmkeep/cache
# env files: root's, readable by the service's group, never writable by it
sudo chown root:wasmkeep /etc/wasmkeep/*.env
sudo chmod 640 /etc/wasmkeep/*.env
# the secrets key, if you use one: the service's, 0600
sudo chmod 600 /etc/wasmkeep/secrets.key
```

Then add `UMask=0077` to the unit (as above), `sudo systemctl daemon-reload`,
and restart. An env file the server will not accept stops the start. The full list of changes is in
[upgrading to 0.8.0](upgrading-to-0.8.md).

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
