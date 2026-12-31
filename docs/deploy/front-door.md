# Load balancer and firewall

Send traffic to a cluster, and close every other door. If you have one server,
you only need [Caddy in front](single-node.md#4-put-a-reverse-proxy-in-front).

```text
clients
   │  HTTPS, WebSockets
load balancer (TLS)
   │  plain HTTP, private network, port 8080
node a     node b     node c       any node takes any request,
   └────────── port 7443 ──────────┘      and forwards it to the actor's node
```

## Firewall

| Port | Who may reach it |
| --- | --- |
| `--listen`, 8080 here | The load balancer only |
| `--cluster-listen`, 7443 here | The other nodes only |
| `--metrics-listen` | Your Prometheus only. Use its IP address, or add `--metrics-host NAME` ([metrics](../operate/monitoring.md#metrics)) |

**Never open these ports to the internet.** Bind them to private addresses, not
`0.0.0.0`.

## Rules for any load balancer

- **Check health on `GET /_wasmkeep/ready`.** It gives 503 when a node stops,
  cannot reach the bucket or has almost no disk left. `/_wasmkeep/health` only
  says that the process runs.
- **Wait at least 60 seconds for a node's answer.** When a node dies, the others
  can hold a `GET` for 25 seconds (`--failover-wait-secs`), then 30 more on the
  new node ([why](../operate/failover-and-scaling.md)).
- **Pass WebSocket upgrades,** with an idle timeout above 30 seconds.
- **Never retry on 503.** Some requests ran before the 503, so a write could run
  twice.
- **Replace `X-Forwarded-For`,** never add to it. Pass `Host` and
  `X-Forwarded-Proto`.
- **Set `--max-queued-bytes-per-client 0` on the nodes**
  (`max-queued-bytes-per-client = 0` under `[limits]` in a node file). Otherwise
  all your WebSocket clients share the limit of one, because they all have the
  balancer's address
  ([queued bytes](../reference/socket-limits.md#queued-bytes)).
- **Close the connection to the node when the client leaves.** Otherwise the
  node can run a waiting request for nobody.

You do not need sticky sessions. Limits that you can meet: the node answers 431
to headers above 64 KiB or more than 100 fields, and closes a client that reads
nothing for 60 seconds.

## Route by actor (recommended)

Any node works, but a request to the wrong node costs one more hop. To avoid it,
send each actor's path, `/actor/<class>/<name>`, always to the same node.

### HAProxy

```haproxy
frontend public
    mode http
    bind :443 ssl crt /etc/haproxy/site.pem alpn http/1.1
    http-request set-header X-Forwarded-Proto https
    # Client IP for actors: replace whatever the client sent.
    http-request del-header X-Forwarded-For
    option forwardfor
    default_backend wasmkeep

backend wasmkeep
    mode http
    balance uri depth 3
    hash-type consistent
    option httpchk
    http-check send meth GET uri /_wasmkeep/ready ver HTTP/1.1 hdr Host shop.example.com
    http-check expect status 200
    # Above the failover wait (25 s) plus a forward to the new owner.
    timeout server 60s
    timeout tunnel 1h
    # A node that refuses the connection: try another one.
    retries 2
    option redispatch
    # The client left while its request waited: close the node's side too.
    option abortonclose
    default-server inter 2s fall 2 rise 2
    server a 10.0.0.11:8080 check
    server b 10.0.0.12:8080 check
    server c 10.0.0.13:8080 check
```

`balance uri depth 3` uses the first three parts of the path: `/actor`, the
class and the name. The health check needs one of your app's hostnames if you
use a [node file](../reference/node-file.md) with hostnames.

**Do not add `retry-on 503`.** If every `GET` of your app only reads, you can
retry those alone: `retry-on conn-failure 503` with
`http-request disable-l7-retry unless METH_GET`.

We have not tested this example with a request that waits for a failover. Check
with your version that `abortonclose` closes the node's side when a client
leaves. The node then counts `outcome="left"` in
`wasmkeep_failover_waits_total`.

### nginx

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      close;
}
map $uri $wasmkeep_actor {
    ~^(/actor/[^/]+/[^/]+)  $1;
    default                 $uri;
}
upstream wasmkeep {
    hash $wasmkeep_actor consistent;
    server 10.0.0.11:8080;
    server 10.0.0.12:8080;
    server 10.0.0.13:8080;
}
server {
    listen 443 ssl;
    ssl_certificate /etc/nginx/site.pem;
    ssl_certificate_key /etc/nginx/site.key;
    client_max_body_size 16m;                              # as WasmKeep; the default is 1m
    location / {
        proxy_pass http://wasmkeep;
        proxy_http_version 1.1;
        proxy_set_header Host $host;                       # the client's, not the upstream's name
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_set_header X-Forwarded-For $remote_addr;     # replace, never append
        proxy_read_timeout 1h;
    }
}
```

Open-source nginx has no active health checks. Add an external check of
`/_wasmkeep/ready`, or use HAProxy.

### Caddy

`lb_policy uri_hash` uses the whole address, so two paths of one actor can go to
different nodes. That is correct, only slower.

## Health checks with several apps on a node

With a [node file](../reference/node-file.md) that has hostnames, send one of
them in the check: `Host: shop.example.com` with `GET /_wasmkeep/ready`. It
checks that app only, so check each app.

| Request | Answer |
| --- | --- |
| Unknown `Host` | 421 |
| No `Host` | 400 on HTTP/1.1, 421 on HTTP/1.0 |
| `/_wasmkeep/health`, any host | The process runs. It does not say that an app is ready |
| `/_wasmkeep/ready` on the metrics port | 404 |

## Client addresses

An actor that reads `X-Forwarded-For` trusts what the load balancer wrote. So
the load balancer must **replace** that header, and nobody else may reach the
nodes. WasmKeep passes request headers on without change, except its own
`x-wasmkeep-*` headers, which clients cannot set.

## Static files

Do not serve pages, images or videos from actors: each file would go through one
actor on one node. Use one of these:

- [Static assets](../build/static-assets.md): deploy the files with the app.
  Every node serves them.
- The proxy or a CDN. Send `/actor/*` to WasmKeep and the rest to your files.
  With Caddy:

```caddy
example.com {
    @actors path /actor/* /_wasmkeep/health /_wasmkeep/ready
    handle @actors {
        reverse_proxy 10.0.0.11:8080 10.0.0.12:8080 10.0.0.13:8080 {
            health_uri /_wasmkeep/ready
        }
    }
    handle {
        root * ./public
        file_server
    }
}
```

If your app gives links to its [files](../build/files.md), add
`/_wasmkeep/blobs/*` to `@actors`. Clients need no other `/_wasmkeep/` path.

## WAF and rate limits

Filter attacks before they reach WasmKeep: with a CDN, a WAF at the proxy, or
rate limits in the load balancer. WasmKeep's own
[limits](../reference/security.md#limits-at-a-glance) are only a last defence.
Keep the body limit of your proxy at 16 MB or less, as WasmKeep's.

You can also set
[rate limits in `wasmkeep.toml`](../reference/project-file.md#limitsname). A
refused request gets 429 with `Retry-After`.

- Each node counts for itself, so more nodes allow more requests.
- Behind a load balancer, the client address is the balancer's: WasmKeep does
  not read `X-Forwarded-For` for these limits. Use a header as the key instead.
  The proxy must remove what the client sent and set the value itself.
- That header is not authentication.
- Deploying a project file without these limits removes them.

## Without a separate load balancer

The three nodes can take the traffic themselves:

| Setup | Good | Bad |
| --- | --- | --- |
| [Nodes with their own HTTPS](https.md#three-nodes-with-one-name), one DNS name | No extra program or machine | DNS does not check health: a dead node still gets connections until caches expire. More forwarding between nodes |
| [Caddy on every node](#caddy-on-every-node), one DNS name | No extra machine | The same, and the Caddys must share their certificates |
| [A floating IP](#a-floating-ip-with-keepalived) and HAProxy on every node | Failover in seconds, health checks, routing by actor | More to set up. One node takes all the traffic |
| A managed load balancer from your provider | Nothing to run, health checks | A monthly cost. Some cannot route by path |
| [An outbound tunnel](#an-outbound-tunnel) and HAProxy on every node | No open port and no public address | All traffic goes through the provider |

### Caddy on every node

Publish one name with the public address of each node, with a short TTL.
WasmKeep listens on the private address and Caddy on the public one:

```caddyfile
app.example.com {
    reverse_proxy 10.0.0.11:8080 {
        header_up X-Forwarded-For {remote_host}   # replace, never append
    }
}
```

**The three Caddys must share their certificates.** Let's Encrypt can ask
[any of the addresses](https://letsencrypt.org/docs/challenge-types/), and each
must be able to answer. Otherwise a renewal can fail weeks later. Choose one:

- [Shared storage](https://caddyserver.com/docs/automatic-https), with a Caddy
  storage module.
- The DNS challenge, with Caddy's module for your DNS provider. Each node then
  holds a key to your DNS.
- One certificate that you renew on one machine and copy to all three
  (`tls cert.pem key.pem`).

The first two need a Caddy built with that module. Try with the authority's
staging address first, because failed tries are limited.

### A floating IP with keepalived

Many providers sell an address that can move between servers. keepalived gives
it to one healthy node, and moves it within seconds if that node fails. Run
HAProxy on each node with the [configuration above](#haproxy).

```keepalived
vrrp_script wasmkeep_ready {
    # This node's own address. With hostnames, add: -H 'Host: shop.example.com'
    script "/usr/bin/curl -fsS --max-time 2 http://10.0.0.11:8080/_wasmkeep/ready"
    interval 2
    fall 2
    rise 2
}

vrrp_instance front {
    state BACKUP              # all nodes start as backup; priority decides
    interface eth1            # the private network
    virtual_router_id 51
    priority 100              # 100, 90, 80 on the three nodes
    advert_int 1
    unicast_peer { 10.0.0.12 10.0.0.13 }   # the other nodes
    virtual_ipaddress { 203.0.113.10/32 dev eth0 }
    track_script { wasmkeep_ready }
}
```

- If your provider moves the address through an API, call it from the
  `notify_master` script instead of `virtual_ipaddress`.
- Set `net.ipv4.ip_nonlocal_bind = 1`, so that HAProxy can start before its node
  has the address.

### An outbound tunnel

A connector on each node opens a connection to the provider and receives your
traffic through it. TLS ends at the provider.

**Do not point a connector at the node on its own machine.** The connector stays
connected when that node is down, and answers its share of the requests with
errors. Put HAProxy between them, with the `wasmkeep` backend [above](#haproxy)
and this frontend:

```haproxy
frontend tunnel
    mode http
    # Only the connector on this machine connects here.
    bind 127.0.0.1:8081
    # Whatever the client sent.
    http-request del-header X-Forwarded-For
    default_backend wasmkeep
```

Point each connector at `http://127.0.0.1:8081`.

- List the servers in the same order on every HAProxy, so that they route each
  actor to the same node. We have not tested this.
- The nodes still listen on their private addresses, and still need port 7443
  between them.
- HAProxy sees the connector's address, not the client's. Read the header that
  your provider sets. Trust it only if nothing but the connectors can reach
  HAProxy and the nodes.
- The provider must pass WebSocket upgrades, and keep an idle connection for
  more than 30 seconds.
