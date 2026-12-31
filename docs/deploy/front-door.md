# The front door: load balancer, WAF and routing

How traffic reaches a cluster on dedicated servers or virtual machines.

```
clients ── HTTPS, WebSockets
   │
   ▼
WAF / CDN (optional)        Cloudflare, or Coraza/ModSecurity at the proxy
   │
   ▼
load balancer               HAProxy, nginx, Caddy or a cloud LB: terminates TLS
   │  plain HTTP to any node's --listen port, on the private network
   ▼
node a     node b     node c       any node takes any request;
   └── forwards to the actor's owner, at most one hop ──┘
                    │
                 bucket            leases, heartbeats, replication
```

- **TLS ends at the load balancer.** Nodes serve plain HTTP on `--listen`;
  bind it to the private network. (Without a load balancer a node can
  [serve HTTPS itself](https.md), and order its certificate.)
- **Any node will do.** If another node owns the actor, the request is
  forwarded there (once, never twice), and the response says which node
  served it (`x-wasmkeep-node`).
- **Health-check `GET /_wasmkeep/ready`**: `503` while a node shuts down,
  cannot reach the bucket or is nearly out of disk
  ([monitoring](../monitoring.md)). `/_wasmkeep/health` only says the
  process answers.
- **WebSockets** need the upgrade passed through and a tunnel or idle
  timeout above 30 s; the usual default of 60 s works (WasmKeep pings a
  socket whose client has been silent for 25 s, and closes it 30 s later
  if there is no answer).
- **A server timeout above the failover wait.** When a node dies, the
  others keep a `GET`, a `HEAD` or a WebSocket upgrade for one of its
  actors until they took the actor over, up to 25 s by default
  (`--failover-wait-secs`, see [what a caller sees when a node
  dies](../cluster.md#when-a-node-dies-what-a-caller-sees)), and a kept
  request sent on to the node that took the actor can wait 30 s more
  there. A load balancer that gives up on the node sooner turns that wait
  into its own 504: give it 60 s or more for the node's answer, or lower
  the wait on the nodes to fit.
- **Tell the node when the client is gone.** A kept request is dropped,
  and never run, when its connection closes. If the load balancer keeps
  its connection to the node open after its own client left, the node
  cannot know, and runs the request for nobody once the actor is taken
  over.
- **Request heads up to 64 KiB.** A node answers 431 to a request whose
  head (request line and headers) is larger, or has more than 100 header
  fields. A load balancer that adds headers should leave room for them.
- **A client that stops reading is let go.** A response write that waits
  60 s with nothing taken closes the connection. A load balancer that
  buffers responses is not cut, nor is a client that takes some bytes in
  every 60 s; one whose receive window stays closed that long is.
- **Never expose** the metrics listener (`--metrics-listen`) or the
  node-to-node traffic to the internet. Scrape it by IP address; a dotted
  host name needs `--metrics-host NAME`, else it gets 421
  ([monitoring](../monitoring.md#metrics)).

## Readiness with several apps

For a [node file](../reference/node-file.md) with several apps or a
hostname table:

Health checks on the public port must send one of the app's configured
hostnames, for example `Host: shop.example.com`, with
`GET /_wasmkeep/ready`. This checks that app, so probe each app separately
if the balancer tracks their readiness independently. An unknown host
returns 421; a missing Host returns 421 on HTTP/1.0 or 400 on HTTP/1.1.
The metrics port (`[listen].metrics` / `--metrics-listen`) serves
`/metrics` only: `/_wasmkeep/ready` there returns 404, not readiness.
The public port's `/_wasmkeep/health` works without an app hostname but
checks process liveness only; it is not a readiness substitute.

The HAProxy example below sends an app hostname. Replace it with a
hostname configured on every backend it probes. For nginx, Caddy, cloud
load balancers and the curl probe below, configure the same Host header
(for curl, add `-H "Host: shop.example.com"`).

## Route by actor (recommended)

Hash the actor's path, `/actor/<class>/<name>`, so that every request for
an actor reaches the same node. The first node to get a request for an
actor nobody owns takes its lease, so actors settle where their traffic
arrives and forwarding all but disappears. It is only a hint: when nodes
come and go, ownership still follows the leases, and a request that lands
elsewhere is forwarded.

With an even hash the nodes stay level and placement at wake-up
([ADR 0041](../adr/0041-placement-at-wake-up.md)) sends nothing. When one
node is clearly fuller (calls between actors woke their callees there, or
a node just joined), it sends some cold wake-ups to a lighter node; each
request for such an actor then costs one forward while it stays in
memory, and the hash takes over again once it hibernates. A balancer that
does not hash relies on placement alone to spread actors.

**HAProxy**: `balance uri depth 3` hashes the first three path segments
(`/actor`, the class, the name):

```haproxy
frontend public
    bind :443 ssl crt /etc/haproxy/site.pem alpn http/1.1
    # Client IP for actors: replace whatever the client sent.
    http-request del-header X-Forwarded-For
    option forwardfor
    default_backend wasmkeep

backend wasmkeep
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

`timeout server` is how long HAProxy waits for a node's answer: it must
be longer than the nodes' failover wait, or HAProxy answers 504 while the
node still holds the request. `option redispatch` with `retries` sends a
request whose connection a node refused (it just died, and its health
check has not failed yet) to another node, where it can be kept, instead
of failing it; it applies to connections that could not be opened, so no
request is sent twice. **Do not add `retry-on 503`**, or let another proxy send a
request again on a 503: not every 503 comes before the app has seen the request. An app
can answer 503 itself, and a node does with `x-wasmkeep-outcome: unknown` when a request
ran and its answer was lost ([what a caller sees when a node
dies](../cluster.md#when-a-node-dies-what-a-caller-sees)). HAProxy retries on the status
alone, so a write could run twice. Where every `GET` of your app only reads, it is safe for those:
`retry-on conn-failure 503` with `http-request disable-l7-retry unless METH_GET`. A
starting node needs neither: it refuses connections. `option abortonclose` asks HAProxy to give up a
request whose client closed its connection before an answer, and so to
close its connection to the node: that is what lets a node drop a kept
request nobody waits for. This example was not run against HAProxy with a
kept request: check with your version that a client's departure closes
the node's side while HAProxy waits for the answer (the node then counts
`outcome="left"` in `wasmkeep_failover_waits_total`). Another proxy needs
its own equivalent; without one, a kept `GET` runs after the takeover for
a client that has left.

**nginx**: hash a variable holding the actor's path:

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

Open-source nginx has no active health checks: pair it with an external
check of `/_wasmkeep/ready`, or use HAProxy. **Caddy** is the simplest for
one node (see [one server](single-node.md#4-put-a-reverse-proxy-in-front));
for a cluster its `lb_policy uri_hash` hashes the whole URI, so requests to
different paths of one actor may land on different nodes (correct, with a
forwarding hop).

## Client addresses

WasmKeep passes request headers through to actors unchanged, except its own
`x-wasmkeep-*` (stripped or set) and, when a node forwards a request to the
actor's owner, hop-by-hop headers (`Connection`, `Keep-Alive`, `TE`,
`Upgrade` and the like, and any header `Connection` names; RFC 9110
section 7.6.1). An actor that reads
`X-Forwarded-For` trusts whatever the load balancer put there: the load
balancer must **replace** the header, not append to it, and nodes must be
reachable only through it.

Nodes also give each client address a ceiling on the bytes its
WebSockets may hold queued, an eighth of the app's by default. Behind a
load balancer every socket has the balancer's address, so all clients
share that eighth: start the nodes with `--max-queued-bytes-per-client 0`
(`max-queued-bytes-per-client = 0` under `[limits]` in a node file) to
leave only the app's and the process's ceilings
([queued bytes](../reference/socket-limits.md#queued-bytes)).

## Static files

Do not serve static files (HTML, JavaScript, CSS, images, fonts, video,
documents) from actors. There are two other ways. Deploy them with the app:
every node serves its [static assets](../static-assets.md) without waking an
actor, within the limits there. Or serve them from the front door: the reverse
proxy itself, or object storage behind a CDN. In that case, route actor paths (`/actor/...`) to
WasmKeep, and everything else to the static origin.

Actors are for state with an identity: one instance per name, one event
at a time, a lease and a database. A file has neither. Served by an actor,
every request would go through the instance pool and the Wasm sandbox,
take the actor's lease (so one node serves it, not all of them), and the
guest would have to implement caching headers (`ETag`, 304 answers) and
range requests (needed for video) itself. A node's static assets, a web server
or a CDN do all of that from disk or cache at almost no CPU cost.

**Caddy**, files from a directory and actors on the nodes:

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

An app that hands out links to its [files](../files.md) needs
`/_wasmkeep/blobs/*` in `@actors` too. Clients need no other `/_wasmkeep/`
path: the rest are for the nodes, which reach each other directly, so the front
door does not forward them.

With a CDN, the same split works: the static paths go to a bucket or
static host, the rest to your load balancer.

A few small files embedded in a component (an admin page, a favicon) are
fine; large media belongs on a static origin.

## WAF and rate limits

Filter and rate-limit at the edge: a CDN such as Cloudflare, or a WAF at
the proxy (OWASP Core Rule Set with Coraza or ModSecurity), and per-client
rate limits in the load balancer (HAProxy stick tables, nginx
`limit_req`). WasmKeep's own limits are a backstop, not a WAF: a connection
cap, 30 s to send headers, 16 MB request bodies, WebSocket message and
socket caps ([security model](../security.md)). Keep the edge's body limit
at or below 16 MB.

## Without a separate load balancer

Every WasmKeep node already routes: whichever node a request reaches, it is
served by the actor's owner. What a load balancer adds is one address that
survives a node dying, TLS, and filtering. The three servers can provide
those themselves.

| Setup | Pros | Cons |
| --- | --- | --- |
| **DNS round robin, Caddy on every node** | No extra machine | The Caddys have to [share their certificates](#dns-round-robin-with-caddy); a dead node keeps getting a share of new connections until DNS caches expire (browsers usually retry another address, many API clients do not); no health checks; no routing by actor, so more forwarding |
| **A floating IP moved by keepalived, HAProxy on the nodes** | No extra machine; failover in seconds; health checks and routing by actor | One node takes all incoming traffic at a time; keepalived to set up |
| **A managed load balancer** (Hetzner, DigitalOcean, AWS...) | Nothing to run; health checks | A small monthly cost; some cannot hash on a path prefix |
| **An outbound tunnel, HAProxy on the nodes** | No inbound port and no public address on the nodes; TLS ends at the provider | Every request goes through the provider; a connector to run on each node; needs the loopback load balancer [below](#an-outbound-tunnel) |

### DNS round robin with Caddy

Publish one name with every node's public address (three `A` or `AAAA`
records, short TTL), and run Caddy beside WasmKeep on each node. WasmKeep
listens on the node's private address (`--listen 10.0.0.11:8080`, the
address the other nodes forward to); Caddy takes the public one:

```caddyfile
app.example.com {
    reverse_proxy 10.0.0.11:8080 {
        header_up X-Forwarded-For {remote_host}   # replace, never append
    }
}
```

**The three Caddys need one place for their certificates.** The authority
checks the name by a request to any of the three addresses, and
[every one of them has to answer](https://letsencrypt.org/docs/challenge-types/).
Three Caddys on their own do not know of each other's checks: a
certificate may come by luck, and its renewal fail weeks later. Choose one:

- **[Shared storage](https://caddyserver.com/docs/automatic-https)** for all
  three, through one of Caddy's storage modules. They then act as one: any
  of them answers, and one renews for all.
- **The DNS challenge,** with Caddy's module for your DNS provider. No request
  to the nodes is needed. Each node then holds a key to your DNS.
- **A certificate that you bring,** renewed on one machine and copied to all
  three (`tls cert.pem key.pem` in the Caddyfile).

Both kinds of modules need a Caddy that was built with them. Try it against the
authority's staging address first: failed tries count against a limit.

Requests for an actor owned elsewhere are forwarded by WasmKeep over the
private network.

### A floating IP with keepalived

Most providers sell an address you can move between servers (Hetzner,
OVH, Scaleway, DigitalOcean reserved IPs, or a VRRP address on your own
network). keepalived on each node holds it on one healthy node and moves
it within seconds when that node or its WasmKeep stops answering. HAProxy
on every node (configured as above, with routing by actor and
`/_wasmkeep/ready` checks against all three nodes) terminates TLS on the
floating address:

```keepalived
vrrp_script wasmkeep_ready {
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

On providers whose floating IP is moved through an API (Hetzner Cloud,
DigitalOcean), call it from keepalived's `notify_master` script instead of
announcing the address with `virtual_ipaddress`. Bind HAProxy to the
floating address with `net.ipv4.ip_nonlocal_bind = 1`, so every node can
start it before holding the address.

### An outbound tunnel

Some providers reach your servers through a connector: a process on each
machine that dials out to the provider and receives the traffic for your
name over that connection. No inbound port is opened, the nodes need no
public address, and TLS ends at the provider. Run one connector on each
node, all for the same name; the provider spreads requests over the
connectors that are connected.

The obvious configuration is wrong for a cluster. A connector that sends
its traffic to the node on its own machine (`http://10.0.0.11:8080`) has
that node as its only origin. The connector is its own process: it stays
connected while WasmKeep on that machine is stopped, restarting or not
ready, so it keeps receiving its share of the requests, and answers each
with a gateway error for as long as its node is down. The other nodes are
healthy the whole time and get none of that share.

Put this guide's load balancer between each connector and the nodes,
bound to loopback. HAProxy on every node, with the `wasmkeep` backend
[above](#route-by-actor-recommended) (all three nodes, checked on
`/_wasmkeep/ready`, hashed by actor), and this frontend in place of the
public one:

```haproxy
frontend tunnel
    # Only the connector on this machine connects here.
    bind 127.0.0.1:8081
    # Whatever the client sent; see "Client addresses" below.
    http-request del-header X-Forwarded-For
    default_backend wasmkeep
```

Point each connector at `http://127.0.0.1:8081`. A request now reaches a
node that is ready whichever connector received it, and the same node for
the same actor from all three, as long as every HAProxy lists the same
servers in the same order (the consistent hash depends on it; not
exercised here). A machine that is down takes its connector down with
it, and the provider stops using that connector.

- **TLS** is the provider's: no certificate on the nodes, so no `ssl` on
  the `bind` line.
- **The nodes still listen on the private network** (`--listen
  10.0.0.11:8080`): the HAProxy of the other machines sends to them
  there. Nodes forward to each other on the cluster listener (port 7443
  in the [three-node guide](three-nodes.md)), which must stay reachable
  between the machines.
- **Client addresses.** HAProxy sees the connector, at 127.0.0.1, so
  `option forwardfor` would write that. The client's address is in
  whatever header the provider sets: read that one in your actors. The
  frontend deletes `X-Forwarded-For`, which may be the client's own
  invention; keep it only if your provider replaces what the client
  sent. An actor may trust the provider's header only while nothing but
  the connectors can reach HAProxy and the nodes
  ([Client addresses](#client-addresses)).
- **WebSockets** need the provider to pass the upgrade and to keep an idle
  connection open for more than 30 s, as for any proxy in front.

### Plain DNS round robin, no proxy at all

Each node can [serve HTTPS itself](https.md#three-nodes-with-one-name), with one
certificate for all three, which they order and renew themselves. It has the same drawbacks as DNS with Caddy, and WasmKeep
filters nothing: it has its protective limits and the app's
[ingress limits](../project-file.md#ingress-limits).

## Application admission policies

Configure [ingress limits](../project-file.md#ingress-limits) in the app's
project file. These run on the receiving node before front or actor work.
A 429 response carries `Retry-After`; pass it through to clients. Each
node has its own budget, so adding nodes changes the total allowance.
WebSocket handshakes count once; existing frames do not.

The TCP peer behind this load balancer is the load balancer. WasmKeep
does not trust `Forwarded` or `X-Forwarded-For` for these policies and has
no trusted-proxy IP option in this release. If an edge supplies a header
key, configure it to discard client input and set the value itself, and
keep the node's public listener reachable only through that edge. The
header is an admission key, not authentication. Keep listener and network
flood protection at the edge.

A deploy of the whole project replaces the policies, and one without any
removes them. A deploy with flags alone keeps them.
