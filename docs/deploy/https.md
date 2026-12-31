# HTTPS without a proxy

A node can serve HTTPS itself. It orders a certificate for each of your
hostnames, for free, and renews it in time. Or you bring one of your own. No
restart is needed for a new one, and no connection closes for it.

**Do you want this?** You save a program on each server, and a hop. Several
nodes that share one name need nothing else: they have one certificate
together. [Caddy](single-node.md#4-put-a-reverse-proxy-in-front) in front is the
better choice if you need HTTP/2, or if other sites run on the same server. The
node speaks HTTP/1.1 and WebSockets.

## Automatic certificates

You need a [bucket](three-nodes.md), a server that the internet reaches at ports
80 and 443, and a DNS record for each name that points to it.

**1. A secrets key for the app**, if it has none yet. The certificate's private
key is sealed with it before it goes to the bucket. Every node of the app has the
same file; [keep a copy](#where-the-key-is).

```bash
sudo wasmkeep secrets new-key --out /etc/wasmkeep/shop.key
sudo chown wasmkeep /etc/wasmkeep/shop.key
```

**2. The [node file](../reference/node-file.md)**, `/etc/wasmkeep/wasmkeep-node.toml`:
the two ports, and `[certificates]` with its two lines. Each node has its own
addresses and `node-id` in it.

```toml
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

`terms-agreed` says that you agree to the terms of service of
[Let's Encrypt](https://letsencrypt.org/repository/). Without it the node does
not start, and tells you where they are.

**3. The right to open ports below 1024**, which `sudo systemctl edit wasmkeep`
gives to the service:

```ini
[Service]
# No dump of the memory with the key in it, should the process ever crash.
LimitCORE=0
AmbientCapabilities=CAP_NET_BIND_SERVICE
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
ExecStart=
ExecStart=/usr/local/bin/wasmkeep serve --bucket s3://my-bucket/prod \
  --node-file /etc/wasmkeep/wasmkeep-node.toml
```

In a cluster, turn this on once every node runs this version: another one does not
answer the authority when that asks it on port 80.

**4. Restart, and look:**

```bash
sudo systemctl restart wasmkeep
curl https://shop.example.com/_wasmkeep/health    # ok
wasmkeep cluster status --bucket s3://my-bucket/prod
```

The first certificate takes some seconds, and up to a minute more until every node
has it. Until then port 80 answers 503, and port 443 refuses the name. The log of the
node that ordered it says `certificate shop.example.com: new`, with its end and when it
is renewed.

Port 80 has to stay open: Let's Encrypt asks there each time whether the name is
yours. The node answers that itself, before your app and before it sends anybody
on to HTTPS.

Without a node file, the same for an app of its own:

```bash
wasmkeep serve --bucket s3://my-bucket/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/shop.key \
  --https-listen 0.0.0.0:443 --http-listen 0.0.0.0:80 \
  --auto-certificates shop.example.com --acme-terms-agreed
```

### Try it without using up a limit

Let's Encrypt limits [how often](https://letsencrypt.org/docs/rate-limits/) a name
may fail and be ordered. If you are not sure of your DNS or firewall, begin with its
staging authority. No browser trusts what that issues, and its limits are wide:

```toml
[certificates]
auto = true
terms-agreed = true
authority = "letsencrypt-staging"
```

Take the line out when `cluster status` shows a certificate, and restart each node. The
trial certificate is replaced at once. The other way does not happen: a node set to
staging leaves a real certificate alone, even one that has ended, and its log says so.

Our tests order from an authority of their own, over real connections, not yet from
Let's Encrypt itself: if something differs, please
[tell us](https://github.com/WasmKeep/wasmkeep/issues).

### Settings

| Key of `[certificates]` | Meaning |
| --- | --- |
| `auto` | `true`: order one for every hostname of the file's apps. A `[[certificate]]` for the same name is used instead. |
| `terms-agreed` | You agree to the terms of service of the authority. |
| `authority` | `"letsencrypt"` (the default), `"letsencrypt-staging"`, or the `https://` address of another ACME authority's directory. |
| `contact` | An e-mail address that the authority may write to. Let's Encrypt sends none. |

A name that no public authority gives a certificate for (`intranet`, an address)
stops the start: [bring one](#a-certificate-that-you-bring) for it. Wildcards are not
ordered: they need a check by DNS.

### When it does not work

`wasmkeep cluster status` has a line for each hostname with the end of its
certificate, the last try and the next one, and a warning with the reason if the last
try failed. The log says the same. The usual ones:

- **`asked from here, port 80 of NAME answered ...`** is what the node was told when it
  asked as the authority does. Nothing or a time-out: the firewall, or a DNS record
  that points elsewhere. A 404 or another text: another program answers. Look at an
  `AAAA` record too: the authority prefers IPv6.
- **A node waits longer after each failure:** a minute, ten, then 100, then a day. Once
  you mended the cause, do not wait:

  ```bash
  wasmkeep certificate retry --bucket s3://my-bucket/prod --app acme/shop --host shop.example.com
  ```

- **`3 certificates in seven days`:** no more are ordered for that name in that time,
  whatever you do, because the authority would refuse them. The one that is served
  goes on.
- **`sealed with key ..., which this node does not hold`:** give the node the secrets
  key that the others have. If that key is lost, make a new one, give it to every node,
  and put a new account in the place of the old:

  ```bash
  wasmkeep certificate retry --bucket s3://my-bucket/prod --app acme/shop --host shop.example.com \
    --new-account --key /etc/wasmkeep/shop.key
  ```

An old certificate is served for as long as it is good, and is renewed when a third of
its life is left. So there are weeks to mend something. The
[alert](../monitoring.md#alerts-worth-having) `WasmKeepCertificateNotOrdered` tells you
after a day.

To change from one real authority to another, change `authority` on every node. Each
certificate then moves when it is due. To move one before that, add `--replace` to
`certificate retry`: the nodes order it within an hour. So also if its private key may have been read by others.

## A certificate that you bring

For a node without a bucket, a certificate of your company's authority, a
wildcard, or the one that a CDN gives for the server behind it. These steps use
certbot, and go on from [One server](single-node.md), step 3, with the app
running on `127.0.0.1:8080`. Put your name in the place of
`shop.example.com`.

### 1. A folder for the certificate, and a first one

The service does not run as root, and certbot keeps its keys for root. So the
node reads a copy, in a folder of its own:

```bash
sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep /etc/wasmkeep/tls
sudo install -d -m 755 /var/lib/wasmkeep/acme
```

The node needs a certificate to start, and certbot needs the node on port 80 to
get one. A certificate that you sign yourself ends the circle; it is replaced
in step 4.

```bash
sudo openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 \
  -subj /CN=shop.example.com -addext subjectAltName=DNS:shop.example.com \
  -keyout /etc/wasmkeep/tls/key.pem -out /etc/wasmkeep/tls/cert.pem
sudo chown root:wasmkeep /etc/wasmkeep/tls/key.pem /etc/wasmkeep/tls/cert.pem
sudo chmod 640 /etc/wasmkeep/tls/key.pem /etc/wasmkeep/tls/cert.pem
```

### 2. The ports

`sudo systemctl edit wasmkeep` opens a file that is added to the unit. Ports
below 1024 need a right that the unit does not have:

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

Write `[::]:443` and `[::]:80` to take IPv6 too. Then restart, and open ports
80 and 443 in the firewall. Keep 8080 closed: it is for you and your health
checks.

```bash
sudo systemctl restart wasmkeep
curl -k https://shop.example.com/_wasmkeep/health    # ok
```

### 3. What copies a new certificate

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

### 4. The certificate

```bash
sudo certbot certonly --webroot -w /var/lib/wasmkeep/acme -d shop.example.com \
  --key-type ecdsa --deploy-hook /usr/local/bin/wasmkeep-certificate
```

Within 15 seconds the log says `a new certificate`, with its names and its end.
certbot remembers these settings, and its timer renews. Check that with
`sudo certbot renew --dry-run`.

Our tests run the `openssl` command, a challenge in that folder and the script. We
have not tried certbot itself or a real authority yet: if something differs, please
[tell us](https://github.com/WasmKeep/wasmkeep/issues).

## What the node does

- **A changed pair of files is taken when it is good:** both files are whole, the key is
  the certificate's, it is valid now, and every app name and IP address it
  served still has a valid certificate. Without an app table, every DNS name
  and IP address on the previous certificate counts. If coverage would be
  lost, the node keeps the old pair. The log and
  `wasmkeep_https_certificate_refused` name each missing host.
  The two files need not change at the same moment.
- **A certificate that ends** and was not renewed is told in the log once a day from 14 days before,
  in `wasmkeep cluster status`, and by two
  [alerts](../monitoring.md#alerts-worth-having). After its end clients refuse
  it. The node goes on, and never sends anybody to plain HTTP.
- **Only names that a certificate is for** reach the app: any other gets 421, on both
  ports, whatever certificate the client accepted. Health checks are answered by any
  name.
- **Port 80 sends clients on** to the same address over HTTPS (308), and answers a
  certificate authority's challenges. Behind an address that maps ports, as a
  container's, say the port that clients see: `--https-public-port 443`.
  The answers for a name whose certificate is ordered here are looked up in the bucket,
  four times a second at most: whoever asks with made-up tokens, from however many
  addresses, does not keep the authority from its answer.
- **The app learns where a client comes from.** The node drops what the client
  says in `Forwarded`, `X-Forwarded-*` and `X-Real-IP`, and sets
  `X-Forwarded-Proto`, `X-Forwarded-For` and `X-Forwarded-Host` itself. So
  `scheme()` says `https`, on whatever node the actor runs. It vouches for those
  three alone: `X-Client-IP`, `True-Client-IP` or `CF-Connecting-IP` are what the
  client sent, unless a CDN in front sets them and nobody else can reach the port.
  **On `--listen` it
  leaves these headers as they come, because there a proxy sets them:** do not
  open that port to the internet.
- **256 connections for each client address** at once, on both ports together
  (`--max-connections-per-address`). An open WebSocket does not count, so many
  people behind one address can each keep a page open. A browser that loads a
  page holds up to six for about 30 seconds after its last request. If hundreds
  of people come from one address, or a CDN is in front, raise the limit; 0 is
  none.
- **Strangers can shut out your clients, not you.** Some 39
  addresses that connect, stay silent and come again can hold every place of the two
  ports. Your health checks and the nodes' own calls are not touched. If you expect
  attacks, put a service in front that protects against them. The two ports leave a
  tenth of `--max-connections` (256 at most) to `--listen`, for your checks. One
  address has 16 handshakes under way at once, and more wait. All handshakes together
  compute on a quarter of the processor's cores at most, one at least.
- **TLS 1.3 and 1.2.** There is no setting for ciphers. Prefer a P-256 key
  (`--key-type ecdsa`): a handshake with RSA costs the node far more.
- **No `Strict-Transport-Security`.** Send it from your app once HTTPS has worked
  for a while: browsers remember it, and then nobody can click a wrong
  certificate away. A site of files alone needs a
  [proxy](../build/static-site.md#4-caching-and-headers) to send this header.

## Several names, several apps

A client gets the certificate of the name it asks for, else a wildcard's, else
the first. So whoever asks by address, or for a name you do not have, reads the names
of the first certificate: put the one there whose names may be known. On the command line repeat `--tls-cert` and `--tls-key`. In a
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

A hostname of the file that no certificate is for is a warning at the start.

## Three nodes with one name

Give the name one DNS address record for each node, and every node the same
`[listen]` ports and `[certificates]`, with `public` on its private address as in
[Three nodes](three-nodes.md). A request reaches the actor whichever node it
came to.

One node orders the certificate, and every node serves it within a minute. The authority
may ask any of them: each finds the answer in the bucket. If the node that orders stops,
another goes on with the same order after 15 minutes. A node that is started later serves
the certificate at once.

With a certificate that you bring, get it on one machine with certbot's plugin for your
DNS provider, and copy both files to the three from the hook (`scp`, then `mv` on the
node). `certbot --webroot` does not work there: the authority asks one of the three, and
only one has the answer.

There is no health check in DNS: a node that is down keeps its share of new
connections until DNS caches expire. If that is too long, use a
[load balancer or a floating address](front-door.md#without-a-separate-load-balancer).

## What this does not replace

- **A load balancer:** it notices a node that is down.
- **A CDN:** nothing is kept nearer to your users.
- **Protection against floods:** the limit for one address stops one client, not
  thousands of them.
- **A proxy for other sites:** two programs cannot share port 443.

Without a proxy a restart shows: a connection is refused for the seconds until the
node listens again, where a proxy would have answered 502.

## Where the key is

**One that is ordered** is in the bucket, under the app's `tls/` folder, sealed with the
app's secrets key; so is the account at the authority. In the clear it is in the memory
of each node alone. That means:

- **Who has the secrets key and can read the bucket has the certificate's private key**,
  and can pass for your site. If the secrets key may be known to others, change it
  ([`secrets rotate-key`](../cluster-deploying.md#secrets-in-the-bucket), which seals the
  certificates again), then have a new certificate ordered with
  `certificate retry --replace`, and
  [revoke](https://letsencrypt.org/docs/revoking/) the old one.
- **Without the secrets key it cannot be read**, not from a copy of the bucket either. If
  you lose the key you lose no name: [another is ordered](#when-it-does-not-work).

**One that you bring** is in its two files. The node refuses a key that other users can
read, and a folder in which they can write. It never writes that key: not to a log, the
bucket or a [backup](backup-and-restore.md). A snapshot of the whole disk, as some
providers make, holds the files.

Either way it is in the memory of the node's process, which also runs your app's code.
Guests have no files and cannot read that memory.

[Who changed an app](changes.md) shows `certificate retry`, and no certificate that a node
ordered or took from a file. The node's log has each one, with its end. A certificate from
a public authority is listed in public logs, so its names are known to everybody.
