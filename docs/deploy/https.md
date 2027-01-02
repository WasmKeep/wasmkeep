# HTTPS

There are three ways to serve your app over HTTPS:

| Way | Choose it if |
| --- | --- |
| [Caddy in front](single-node.md#4-put-a-reverse-proxy-in-front) | You have one server without a bucket, other sites on the same server, or need HTTP/2 |
| [The node orders its certificate](#automatic-certificates) | You have a bucket. Several nodes can share one name |
| [You bring the certificate](#a-certificate-that-you-bring) | You need a wildcard, or a certificate from your company or your CDN |

With the last two, the node serves HTTPS itself. It speaks HTTP/1.1 and
WebSockets. A new certificate needs no restart and closes no connection.

## Automatic certificates

The node gets a free certificate from Let's Encrypt for each hostname, and
renews it. You need:

- a [bucket](buckets.md), and its credentials in the unit
  ([how](single-node.md#5-start-with-a-bucket));
- a DNS record for each name, which points to your server;
- ports 80 and 443 open to the internet. **Port 80 must stay open**: Let's
  Encrypt uses it at each renewal.

**1. Make a secrets key**, if the app has none. It protects the certificate's
private key in the bucket. Give the same file to every node, and
[keep a copy](#where-the-key-is).

```bash
sudo wasmkeep secrets new-key --out /etc/wasmkeep/shop.key
sudo chown wasmkeep /etc/wasmkeep/shop.key
```

**2. Write the [node file](../reference/node-file.md)**,
`/etc/wasmkeep/wasmkeep-node.toml`. Each node has its own addresses and
`node-id`.

```toml
[process]
data-dir = "/var/lib/wasmkeep/data"

[listen]
public = "10.0.0.11:8080"
public-advertise = "http://10.0.0.11:8080"
cluster = "10.0.0.11:7443"
cluster-advertise = "https://10.0.0.11:7443"
https = "0.0.0.0:443"
http = "0.0.0.0:80"

[certificates]
auto = true
terms-agreed = true

[[app]]
name = "acme/shop"
node-id = "shop-1"
hostnames = ["shop.example.com"]
secrets-key = ["shop.key"]
```

`terms-agreed = true` says that you accept the
[terms of Let's Encrypt](https://letsencrypt.org/repository/). The node does not
start without it.

**3. Let the service use ports below 1024.** Run `sudo systemctl edit wasmkeep`
and write:

```ini
[Service]
# No dump of the memory with the key in it, should the process ever crash.
LimitCORE=0
AmbientCapabilities=CAP_NET_BIND_SERVICE
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
ExecStart=
ExecStart=/usr/local/bin/wasmkeep serve --bucket s3://my-bucket/prod \
  --node-file /etc/wasmkeep/wasmkeep-node.toml \
  --cache-dir /var/lib/wasmkeep/cache
```

**4. Restart and check:**

```bash
sudo systemctl restart wasmkeep
curl https://shop.example.com/_wasmkeep/health    # ok
wasmkeep cluster status --bucket s3://my-bucket/prod
```

The first certificate takes some seconds, and up to a minute more to reach every
node. Until then, port 80 answers 503 and port 443 refuses the name. The log
says `certificate shop.example.com: new`. If the node restarts before that, it
goes on with the order about a minute later. If it restarts again and again, the
order can wait 15 minutes.

In a cluster, turn this on only when every node runs the same version of
WasmKeep. Let's Encrypt asks any of the addresses in your DNS, so the first try
can fail while another node still starts. The next try comes a minute later by
itself. If a server is gone for good, take its address out of the DNS.

Without a node file, add these flags to the command of
[your node](three-nodes.md#3-start-the-nodes):

```text
  --secrets-key /etc/wasmkeep/shop.key \
  --https-listen 0.0.0.0:443 --http-listen 0.0.0.0:80 \
  --auto-certificates shop.example.com --acme-terms-agreed
```

### Test your DNS and firewall first

Let's Encrypt [limits](https://letsencrypt.org/docs/rate-limits/) how often a
name can fail. If you are not sure of your setup, add this line to
`[certificates]`:

```toml
authority = "letsencrypt-staging"
```

Browsers do not trust the certificate that you get. When `cluster status` shows
it, remove the line and restart each node. The real one replaces it at once. The
other way does nothing: a node set to staging never replaces a real certificate.

We ran these steps with Let's Encrypt itself on 2027-01-01, with WasmKeep 0.32.0
on three servers: the staging certificate, then the real one. Then we stopped the
server that had ordered it, and another one ordered the next. Every server used
each certificate within a minute or so, without a restart.

### Settings

| Key of `[certificates]` | Meaning |
| --- | --- |
| `auto` | `true`: order one for every hostname of the file's apps. A `[[certificate]]` for the same name is used instead |
| `terms-agreed` | You accept the authority's terms |
| `authority` | `"letsencrypt"` (the default), `"letsencrypt-staging"`, or the `https://` address of another ACME directory |
| `contact` | An e-mail address for the authority. Let's Encrypt sends none |

Wildcards, addresses and private names such as `intranet` cannot be ordered. A
name that no public authority accepts stops the start:
[bring a certificate](#a-certificate-that-you-bring) for it.

### When it does not work

Run `wasmkeep cluster status`. It shows each certificate, its last try, its next
try and the reason of a failure. The old certificate is served as long as it is
valid. Renewal starts when a third of its life is left, so you have weeks to fix
a problem.

| Message | What to do |
| --- | --- |
| `asked from here, port 80 of NAME answered ...` with nothing or a time-out | Check the firewall and the DNS record. Check the `AAAA` record too: the authority prefers IPv6 |
| The same with a 404 or another text | Another program answers on port 80 |
| `3 certificates in seven days` | Wait. No more are ordered for that name in that time. The current one goes on |
| `sealed with key ..., which this node does not hold` | Give this node the same secrets key as the others |

After each failure the node waits longer: a minute, ten, 100, then a day. Once
you fixed the cause, try again now:

```bash
wasmkeep certificate retry --bucket s3://my-bucket/prod --app acme/shop --host shop.example.com
```

**If the secrets key is lost,** make a new one, give it to every node, and start
again with a new account:

```bash
wasmkeep certificate retry --bucket s3://my-bucket/prod --app acme/shop --host shop.example.com \
  --new-account --key /etc/wasmkeep/shop.key
```

**To replace a good certificate early,** for example because someone else may
have its private key, add `--replace`. The nodes order a new one within an hour.
If you change `authority`, each certificate moves when it is due, or now with
`--replace`.

The [alert](../operate/monitoring.md#alerts-worth-having)
`WasmKeepCertificateNotOrdered` tells you about a failure after a day.

### Where the key is

The certificate's private key is in the bucket, under the app's `tls/` folder,
sealed with the app's secrets key.

- **Who has the secrets key and can read the bucket can pretend to be your
  site.** If the secrets key leaked:
  [change it](deploying.md#change-the-secrets-key), run
  `certificate retry --replace`, then
  [revoke](https://letsencrypt.org/docs/revoking/) the old certificate.
- **If you lose the secrets key, you do not lose the name.** The nodes
  [order another certificate](#when-it-does-not-work).

## A certificate that you bring

These steps get one with certbot, on [one server](single-node.md) where the app
already runs on `127.0.0.1:8080`. Use your own name in place of
`shop.example.com`.

### 1. Make a folder and a first certificate

certbot keeps its keys for root, so the node reads a copy:

```bash
sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep /etc/wasmkeep/tls
sudo install -d -m 755 /var/lib/wasmkeep/acme
```

The node needs a certificate to start, and certbot needs the node to get one. So
begin with a temporary one that you sign yourself:

```bash
sudo openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 \
  -subj /CN=shop.example.com -addext subjectAltName=DNS:shop.example.com \
  -keyout /etc/wasmkeep/tls/key.pem -out /etc/wasmkeep/tls/cert.pem
sudo chown root:wasmkeep /etc/wasmkeep/tls/key.pem /etc/wasmkeep/tls/cert.pem
sudo chmod 640 /etc/wasmkeep/tls/key.pem /etc/wasmkeep/tls/cert.pem
```

### 2. Open the ports

Run `sudo systemctl edit wasmkeep` and write:

```ini
[Service]
# No dump of the memory with the key in it, should the process ever crash.
LimitCORE=0
AmbientCapabilities=CAP_NET_BIND_SERVICE
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
ExecStart=
ExecStart=/usr/local/bin/wasmkeep serve \
  --project /var/lib/wasmkeep/app \
  --data-dir /var/lib/wasmkeep/data \
  --cache-dir /var/lib/wasmkeep/cache \
  --listen 127.0.0.1:8080 \
  --https-listen 0.0.0.0:443 \
  --tls-cert /etc/wasmkeep/tls/cert.pem \
  --tls-key /etc/wasmkeep/tls/key.pem \
  --http-listen 0.0.0.0:80 \
  --acme-webroot /var/lib/wasmkeep/acme
```

For IPv6 too, write `[::]:443` and `[::]:80`. Then restart, and open ports 80
and 443 in the firewall. **Keep 8080 closed.**

```bash
sudo systemctl restart wasmkeep
curl -k https://shop.example.com/_wasmkeep/health    # ok
```

### 3. Save the script that copies a new certificate

Save this as `/usr/local/bin/wasmkeep-certificate`, and make it executable
(`sudo chmod 755`). certbot runs it as root after each success.

<!-- test: certificate-hook -->
```bash
#!/bin/sh
# Copies the certificate that certbot just got to where the node reads it.
set -eu
to=${WASMKEEP_TLS:-/etc/wasmkeep/tls}
for f in fullchain:cert privkey:key; do
  install -m 640 -g "${WASMKEEP_GROUP:-wasmkeep}" \
    "$RENEWED_LINEAGE/${f%:*}.pem" "$to/${f#*:}.pem.new"
done
mv -f "$to/cert.pem.new" "$to/cert.pem"
mv -f "$to/key.pem.new" "$to/key.pem"
```

### 4. Get the certificate

```bash
sudo certbot certonly --webroot -w /var/lib/wasmkeep/acme -d shop.example.com \
  --key-type ecdsa --deploy-hook /usr/local/bin/wasmkeep-certificate
```

Within 15 seconds the log says `a new certificate`. certbot renews it from now
on. Check that with `sudo certbot renew --dry-run`.

We test the `openssl` command, a challenge in that folder and the script. We
have not run certbot itself or a real authority. If something differs, please
[tell us](https://github.com/WasmKeep/wasmkeep/issues).

### If a new certificate is refused

The node takes new files only if they are good: both are whole, the key matches,
the certificate is valid now, and it covers every name that the node serves.
Without `hostnames` in a node file, that is every name and address of the old
certificate. If not, the node keeps the old one. The log and
`wasmkeep_https_certificate_refused` say which name is missing. You can change
the two files one after the other.

The node refuses a key that other users can read, and a folder where they can
write. It never copies this key to a log, the bucket or a backup.

## Three nodes with one name

1. Give the name one DNS address record for each node.
2. Give every node the same `[certificates]` and ports, with `public` on its
   private address ([three nodes](three-nodes.md)).

One node orders the certificate and all of them serve it within a minute. A
request reaches its actor through any node.

**DNS does not check health.** A node that is down still gets its share of new
connections until DNS caches expire. If that is too long, use a
[load balancer or a floating address](front-door.md#without-a-separate-load-balancer).

If you bring the certificate, get it on one machine with certbot's plugin for
your DNS provider. Copy both files to each node with `scp`, then `mv` them in
place. `certbot --webroot` does not work here: only one of the three nodes has
the answer.

## Several names, several apps

On the command line, repeat `--tls-cert` and `--tls-key`. In a
[node file](../reference/node-file.md):

```toml
[listen]
public = "127.0.0.1:8080"
https = "0.0.0.0:443"
http = "0.0.0.0:80"
acme-webroot = "/var/lib/wasmkeep/acme"

[[certificate]]
cert = "/etc/wasmkeep/tls/shop.pem"
key = "/etc/wasmkeep/tls/shop.key"

[[certificate]]
cert = "/etc/wasmkeep/tls/blog.pem"
key = "/etc/wasmkeep/tls/blog.key"
```

**A client that asks for an unknown name sees the first certificate.** Put first
the one whose names can be public. The log warns at start about a hostname
without a certificate.

## What to know when the node serves HTTPS

- **The node is not a protection against attacks.** About 39 addresses that open
  silent connections can block your clients. If you expect attacks, put a
  service in front that stops them. Your health checks on `--listen` still work.
- **`--listen` must stay private.** On that port, the node trusts headers such
  as `X-Forwarded-For`, because a proxy sets them there.
- **Client addresses:** on the HTTPS and HTTP ports, the node sets
  `X-Forwarded-For`, `X-Forwarded-Proto` and `X-Forwarded-Host` itself. Do not
  trust `X-Client-IP`, `True-Client-IP` or `CF-Connecting-IP`, unless a CDN sets
  them and nobody else can reach the port.
- **Connection limit:** 256 for each client address, on both ports together. An
  open WebSocket does not count. If hundreds of people share one address, or a
  CDN is in front, raise `--max-connections-per-address`. 0 means no limit.
- **Unknown names get 421.** Health checks work with any name.
- **Port 80 redirects to HTTPS** (308). In a container that maps ports, give the
  port that clients see: `--https-public-port 443`.
- **A restart refuses connections for some seconds.** A proxy would answer 502
  instead.
- **When a certificate ends,** clients refuse it, and the node goes on. The log
  warns once a day from 14 days before, `cluster status` too, and there are two
  [alerts](../operate/monitoring.md#alerts-worth-having).
- **TLS 1.2 and 1.3,** with no setting for ciphers. A P-256 key
  (`--key-type ecdsa`) costs far less than an RSA one.
- **`Strict-Transport-Security` is not set.** Send it from your app once HTTPS
  has worked for a while: browsers remember it, and you cannot take it back
  quickly. For files, use
  [`[[assets.headers]]`](../build/static-assets.md#headers-and-redirects).
- **The names in a public certificate are public.** Authorities publish them in
  logs.
