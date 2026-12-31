# Three nodes

Run your app on three servers that share one bucket. If one server dies, the
others take over its actors about 15 seconds later. Durable writes are not lost.

```text
                 ┌──────────── load balancer (TLS) ────────────┐
                 ▼                       ▼                     ▼
          node a 10.0.0.11        node b 10.0.0.12      node c 10.0.0.13
                 └─ private network: mutual TLS on port 7443 ──┘
                                         │
                            S3-compatible bucket (shared)
```

You need:

- three Linux servers with a private network between them, each on a machine of
  its own;
- an S3-compatible bucket in the same region;
- a load balancer, or
  [DNS alone](front-door.md#without-a-separate-load-balancer).

> **WasmKeep is alpha.** We test clusters in simulation, with real processes,
> and on real buckets with nodes killed under load
> ([results](../about/benchmarks.md#three-nodes-against-a-real-bucket)). They
> have not run under production load yet.

To try it first, use [three nodes on your machine](one-node-to-three.md) or
[in containers](../../deploy/compose/README.md).

## 1. Create the bucket

1. Create a bucket, and credentials that can read, write, list and delete in it.
   [Choosing a bucket](buckets.md) has the settings for each provider.
2. Set the `AWS_*` variables on your machine and check the bucket:

   ```bash
   wasmkeep cluster diagnose --bucket s3://acme-wasmkeep/prod
   ```

   Exit code 0 means that the bucket passed. Do not go on without it.

**Protect these credentials.** Who can write to the bucket can run code on your
cluster. Give them only to the nodes and to whoever deploys.

## 2. Deploy the app

From your project's directory, or any machine with the bucket's credentials:

```bash
wasmkeep deploy --bucket s3://acme-wasmkeep/prod
```

It builds and checks your app, then uploads it. The nodes run what you deployed
last. Here the app is `acme/shop`, as `[app]` in its `wasmkeep.toml` says.
[Deploying](deploying.md) has the rest.

No app yet? Take the counter from a clone of the repository. Its `durable`
feature makes each `POST` wait until the write is in the bucket:

```bash
cd examples/counter && cargo build --release --target wasm32-wasip2 --features durable
wasmkeep deploy --app acme/shop --bucket s3://acme-wasmkeep/prod \
  --actor counter=target/wasm32-wasip2/release/counter.wasm
```

## 3. Start the nodes

On each server:

1. Install WasmKeep with [the installer](single-node.md#1-install-the-binary).
   It makes the user, the directories and the systemd unit.

2. Make a folder (`sudo install -d -m 750 -o root -g wasmkeep /etc/wasmkeep`).
   Write the bucket's settings in `/etc/wasmkeep/env`, owned by root, mode 600:

   ```bash
   AWS_ACCESS_KEY_ID=...
   AWS_SECRET_ACCESS_KEY=...
   AWS_REGION=us-east-1
   # AWS_ENDPOINT=...   # R2, OVHcloud, MinIO
   RUST_LOG=info
   ```

3. In the unit, add `EnvironmentFile=/etc/wasmkeep/env` and replace `ExecStart`.
   This is node `a`. Nodes `b` and `c` have their own id and address:

   ```ini
   ExecStart=/usr/local/bin/wasmkeep serve \
     --app acme/shop \
     --bucket s3://acme-wasmkeep/prod \
     --node-id a \
     --advertise http://10.0.0.11:8080 \
     --listen 10.0.0.11:8080 \
     --cluster-listen 10.0.0.11:7443 \
     --cluster-advertise https://10.0.0.11:7443 \
     --data-dir /var/lib/wasmkeep/data \
     --cache-dir /var/lib/wasmkeep/cache
   ```

4. Start it:

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now wasmkeep
   ```

   The first start takes about 15 seconds.

Close the ports in the firewall:

| Port | Who may reach it |
| --- | --- |
| 8080, the client port | The load balancer only |
| 7443, the cluster port | The other two nodes only. Never the load balancer |

Two rules for every node:

- **Never run two processes with the same node id.** Both could run the same
  actor for a moment. When you replace a machine, stop the old process first.
- **Keep the clocks in sync** (NTP). WasmKeep accepts 1 second of difference
  between two nodes, and between a node and the bucket.

There is no certificate to make for port 7443. Each node makes its own key, and
the others learn it from the bucket.

## 4. Put a load balancer in front

Send traffic to all three nodes, on port 8080. Check their health on
`GET /_wasmkeep/ready`. Any node can take any request: it forwards the request
to the node that runs the actor. You do not need sticky sessions.

[Load balancer and firewall](front-door.md) has HAProxy and nginx
configurations. You can also let the nodes
[serve HTTPS themselves](https.md#three-nodes-with-one-name).

## 5. Check it

```bash
wasmkeep cluster status --bucket s3://acme-wasmkeep/prod
curl -i -X POST https://actors.example.com/actor/counter/alice
#   x-wasmkeep-node: b        (the node that runs the actor)
#   1
```

`cluster status` should show three live nodes, each with `pinned` under TLS.

Now test a failure. Stop the node that answered (`sudo systemctl stop wasmkeep`)
and repeat the request. Another node answers `2` at once. Then try `kill -9` on
the node that answers now. For about 15 seconds, a `POST` gets 503 and a `GET`
waits. After that, another node answers.
[When a server dies](../operate/failover-and-scaling.md) says what clients see.

Next: the [checklist for production](going-to-production.md).

## Running it

| I want to | Read |
| --- | --- |
| Deploy a new version, or go back | [Deploying](deploying.md) |
| Keep secrets | [Secrets in the bucket](deploying.md#secrets-in-the-bucket) |
| Back up the bucket | [Back up and restore](../operate/backup-and-restore.md) |
| Upgrade WasmKeep | [Upgrading](../operate/upgrading.md) |
| Read an app's logs from all nodes | [`wasmkeep logs`](../operate/monitoring.md#read-one-apps-logs) |
| Know why the bucket grows | [History in the bucket](../operate/cluster.md#history-in-the-bucket) |

### Restart a node

Restart one node at a time. A node that stops cleanly gives its actors to the
others. WebSockets to it close, and clients reconnect.

### Add a node

Start it with a new id, and add it to the load balancer. Actors that are in
memory stay where they are. The new node takes others as they wake
([how it scales](../operate/failover-and-scaling.md#how-it-scales)).

### Remove or replace a node

**With `writes = "peer-held"`, do not delete its disk yet.** It can hold
confirmed writes of actors on other nodes. The node's log says when you can
([the steps](../operate/cluster-operations.md#removing-a-node-for-good)).

Drain it first, then stop it:

```bash
wasmkeep cluster drain b --bucket s3://acme-wasmkeep/prod
wasmkeep cluster status --bucket s3://acme-wasmkeep/prod   # wait for STATE drained
sudo systemctl stop wasmkeep                               # on node b
```

You can also stop it without a drain. Its actors still move at once, but alarms
of idle actors can fire late.

### Lose a node

You have nothing to do: the others take over. A write that was not durable can
be lost ([what saved means](../build/what-saved-means.md)).

**With `writes = "peer-held"`, keep the node's data directory**, and start the
node on it again if you can. It can hold confirmed writes that the bucket does
not have yet ([more](../build/what-saved-means.md#what-peer-held-writes-can-lose)).

### Give a node 35 seconds to stop

A clean stop can take about 31 seconds. If it is cut off, the others treat it as
a crash: safe, but slower.

| Where | Setting |
| --- | --- |
| systemd | `TimeoutStopSec=35` (the installer's unit has it) |
| Docker | `--stop-timeout 35` (the default is 10) |
| Kubernetes | `terminationGracePeriodSeconds: 35` |

With `peer-held` classes, allow 50. The last line of a clean stop in the log is
`node lease released`. If it is missing and systemd says
`State 'stop-sigterm' timed out. Killing.`, raise the timeout.

### Move from plain HTTP between nodes to TLS

This is only for a cluster that runs with `--cluster-plaintext accept`. While
one node does, keep port 8080 private.

1. Add `--cluster-listen` and `--cluster-advertise` to each node, and keep
   `accept`. Restart one node at a time.
2. Check `wasmkeep cluster status`: every live node has a cluster address and a
   pin, and there is no warning about plain nodes. **Do not go on before that.**
   A node that refuses plain HTTP cannot reach one without a cluster port, and
   requests get 503.
3. Remove `--cluster-plaintext accept`, one node at a time.

To go back, add `accept` to every node before you remove any cluster port.

## One region

Keep all nodes in one region, next to the bucket. Each durable write and each
change of owner is a round trip to it. Nodes in several regions are on the
[roadmap](../../ROADMAP.md), not in this release.
