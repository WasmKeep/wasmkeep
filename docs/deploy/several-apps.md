# Several apps on one node

Run several apps in one process, each with its own hostname and limits. **Do
this only for apps that trust each other**: they share the CPU and the memory,
and a crash stops all of them. Run code that you do not trust in separate
processes, with separate credentials
([security](../reference/security.md#several-apps-in-one-process)).

**1. Write `node.toml` on the first node.** Use your own addresses and
hostnames. These two apps have no secrets.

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

[The node file](../reference/node-file.md) explains each key.

**2. [Deploy](deploying.md) both apps to the bucket, then start the node:**

```sh
wasmkeep serve --bucket s3://live/prod --node-file node.toml
```

**3. Check each app.** The process can be ready while one app failed to start.
Look for `1` on every line, with one `wasmkeep_app_up` line for each app:

```sh
curl -s http://127.0.0.1:9100/metrics | grep -E '^wasmkeep_(app_up|ready)[{ ]'
```

Without metrics, look for a 200 on each hostname:

```sh
for host in shop.example.com blog.example.com; do
  curl -s -o /dev/null -w "$host %{http_code}\n" -H "Host: $host" \
    http://10.0.0.11:8080/_wasmkeep/ready
done
```

If an app fails, look for `the app's runtime did not start` in the node's log.
The node tries again at least once a minute.

**4. Do the same on the other nodes.** Change the process id, both node ids and
the advertised addresses. Keep the limits.

## Choose the limits

- **Limits count on each node.** On three nodes with even traffic, the shop gets
  300 requests per second. A node cannot use what another did not.
- Keep the `max-sockets` of each app below `max-sockets-per-node`
  ([socket limits](../reference/socket-limits.md)).
- `sql-cpu-budget-ms` and `max-sql-in-flight` limit how much one app's slow
  queries slow the others. In
  [our test](../../bench/results/2026-12-28-sql-pair.csv), they cut the blog's
  p99 from 9.18 to 5.78 ms.
- Watch [refused requests](../operate/monitoring.md#requests-are-refused) on
  each node.
- These limits do not protect the public port. Use a
  [load balancer](front-door.md).
