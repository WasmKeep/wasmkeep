# HTTPS without a proxy

A node can serve HTTPS itself, with a certificate that you bring. It takes a
renewed certificate without a restart, and no connection closes for it.

**Do you want this?** For one server with one name, [Caddy](single-node.md#4-put-a-reverse-proxy-in-front)
is less work: it gets the certificate too. Serve HTTPS from the node when

- you have a certificate already: from your company's authority, a wildcard, or
  the one a CDN gives for the server behind it;
- you want one program less on the server, or fewer hops;
- three nodes share one name, and a load balancer is too much.

The node does not get certificates by itself. It speaks HTTP/1.1 and
WebSockets, not HTTP/2.

## One server

These steps go on from [One server](single-node.md), step 3, with the app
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

- **A changed pair is taken when it is good:** both files are whole, the key is
  the certificate's, it is valid now, and every app name and IP address it
  served still has a valid certificate. Without an app table, every DNS name
  and IP address on the previous certificate counts. If coverage would be
  lost, the node keeps the old pair. The log and
  `wasmkeep_https_certificate_refused` name each missing host.
  The two files need not change at the same moment.
- **A certificate that ends** is told in the log once a day from 14 days before,
  in `wasmkeep cluster status`, and by two
  [alerts](../monitoring.md#alerts-worth-having). After its end clients refuse
  it. The node goes on, and never sends anybody to plain HTTP.
- **Only names that a certificate is for** reach the app: any other gets 421, on both
  ports, whatever certificate the client accepted. Health checks are answered by any
  name.
- **Port 80 sends clients on** to the same address over HTTPS (308), and answers a
  certificate authority's challenges. Behind an address that maps ports, as a
  container's, say the port that clients see: `--https-public-port 443`.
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
certificate and the flags above, `--listen` on its private address as in
[Three nodes](three-nodes.md). A request reaches the actor whichever node it
came to.

**`certbot --webroot` does not work there:** the authority asks one of the three
for the challenge, and only one has it. Get the certificate on one machine with
certbot's plugin for your DNS provider, and copy both files to the three from the
hook (`scp`, then `mv` on the node). A certificate on each node of its own works
too with that plugin, within the authority's limits.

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

The node refuses a key that other users can read, and a folder in which they can write.
The key is in the two files, and in the memory of the node's process, which also runs your
app's code. Guests have no files and cannot read that memory. The node never
writes the key: not to a log, the bucket or a [backup](backup-and-restore.md). A
snapshot of the whole disk, as some providers make, holds the files.

[Who changed an app](changes.md) shows no change of a certificate: that is a file
of this server. The node's log has each one, with its SHA-256. A certificate from
a public authority is listed in public logs, so its names are known to everybody.
