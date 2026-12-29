# Several apps on one node

Use one process for apps whose owners trust each other. Give each app
a hostname and a request budget. A busy shop can then use up its own
burst without spending the blog's tokens.

Save this as `node.toml` on the first node. Replace the addresses and
hostnames with yours. Both apps here run without secrets.

```toml
[process]
id = "edge-1"

[listen]
public = "0.0.0.0:8080"
public-advertise = "http://10.0.0.11:8080"
cluster = "0.0.0.0:7443"
cluster-advertise = "https://10.0.0.11:7443"
metrics = "127.0.0.1:9100"

[limits]
max-sockets-per-node = 10000

[[app]]
name = "acme/shop"
node-id = "shop-1"
hostnames = ["shop.example.com"]
no-secrets = true
requests-per-second = 100
request-burst = 20
actor-cpu-budget-ms = 25
sql-cpu-budget-ms = 40
max-sql-in-flight = 2
max-sockets = 6000

[[app]]
name = "beta/blog"
node-id = "blog-1"
hostnames = ["blog.example.com"]
no-secrets = true
requests-per-second = 40
request-burst = 10
actor-cpu-budget-ms = 10
max-sockets = 3000
```

Start the node against the bucket where you deployed both apps.

```sh
wasmkeep serve --bucket s3://live/prod --node-file node.toml
```

Before moving to the next node, check **each app**. Run this on the
node and look for `1` on every line, including one `wasmkeep_app_up`
line for each app. A process can be ready while an app fails to start.

```sh
curl -s http://127.0.0.1:9100/metrics | grep -E '^wasmkeep_(app_up|ready)[{ ]'
```

Without metrics, check for HTTP 200 on each hostname. If an app fails,
check the node's log for `the app's runtime did not start`. The node
retries at most a minute apart.

```sh
for host in shop.example.com blog.example.com; do
  curl -s -o /dev/null -w "$host %{http_code}\n" -H "Host: $host" \
    http://10.0.0.11:8080/_wasmkeep/ready
done
```

On the next two nodes, change the process id, both node ids and the
advertised addresses. Keep the same limits. With traffic spread evenly,
the shop gets 300 requests per second and up to 60 extra requests from
full buckets. The blog gets 120 per second and up to 30 extra. A node
cannot borrow unused tokens from a neighbour. A shop actor still gets
25 ms per event wherever it runs.

In [five local rounds](../../bench/results/2026-12-28-sql-pair.csv),
the shop's 40 ms SQL budget stopped every long sort and cut the blog's
median p99 from 9.18 to 6.85 ms. Two slots per node lowered it to 5.78 ms.

The [node file](../reference/node-file.md#request-and-actor-limits)
sets the limits. Watch [refusals](../monitoring.md#app-limits) on each
node. Keep each app's [socket cap](../reference/socket-limits.md) below
the node cap. Protect the public listener at the edge.

These settings bound incoming work and guest CPU per event. They leave
total CPU and process memory shared. A crash can stop every app. Run
hostile or mutually untrusted code in separate processes with separate
credentials and OS resource limits. See the [security model](../security.md#several-apps-in-one-process).
