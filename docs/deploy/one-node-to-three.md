# Try three nodes on your machine

Run three nodes and a local bucket on your machine. You will send requests
through each node, kill one, and see its actor come back on another with its
data.

You need Linux, `curl`, and:

- `wasmkeep` ([install it](../start/first-actor.md));
- [rustup](https://rustup.rs) with the `wasm32-wasip2` target, and a C linker
  (`cc`);
- [uv](https://docs.astral.sh/uv/) or `pip`, for the local bucket.

Use one terminal for the whole page, and stay in the clone's directory.

## 1. Get the code

The counter is an example in WasmKeep's repository. Clone the tag of the version
that you installed:

<!-- test: clone -->
```bash
wasmkeep --version
git clone --depth 1 --branch v0.31.0 https://github.com/wasmkeep/wasmkeep && cd wasmkeep
```

## 2. Build the counter

`POST` adds one and `GET` reads the value. The `durable` feature makes each
`POST` wait until the new value is in the bucket. That is why it survives a
killed node ([what saved means](../build/what-saved-means.md)).

<!-- test: build-counter -->
```bash
cargo build --release --target wasm32-wasip2 --features durable \
  --manifest-path examples/counter/Cargo.toml
```

## 3. Start a bucket

[moto](https://github.com/getmoto/moto) is an S3 server in memory. With uv:

<!-- test: moto-uvx -->
```bash
mkdir -p .wasmkeep/cluster
uvx --from 'moto[server]==5.2.5' moto_server -p 9000 > .wasmkeep/cluster/moto.log 2>&1 &
echo $! > .wasmkeep/cluster/moto.pid
```

Or with pip, after `pip install 'moto[server]==5.2.5'`:

<!-- test: moto-pip -->
```bash
mkdir -p .wasmkeep/cluster
moto_server -p 9000 > .wasmkeep/cluster/moto.log 2>&1 &
echo $! > .wasmkeep/cluster/moto.pid
```

Create a bucket named `demo`, and tell WasmKeep where it is:

<!-- test: bucket -->
```bash
until curl -sf -o /dev/null localhost:9000/moto-api/; do sleep 1; done
curl -X PUT -H 'Content-Length: 0' localhost:9000/demo
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
```

For a real bucket, only these `AWS_*` variables change
([by provider](buckets.md#connection-settings-by-provider)).

## 4. Deploy the app

<!-- test: deploy -->
```bash
wasmkeep deploy --app demo/shop --bucket s3://demo \
  --actor counter=examples/counter/target/wasm32-wasip2/release/counter.wasm
```

```text
  class counter: added (open)
demo/shop: version 469fcd8d39aa32f2 is current (deploy 1)
```

The nodes will run this version. Your version id is different.

## 5. Start three nodes

Each node has its own id, data directory, client port (8081 to 8083) and cluster
port (7481 to 7483). Nodes talk to each other on the cluster ports, over mutual
TLS.

<!-- test: start-nodes -->
```bash
wasmkeep serve --app demo/shop --bucket s3://demo --node-id a \
  --data-dir .wasmkeep/cluster/a --listen 127.0.0.1:8081 --advertise http://127.0.0.1:8081 \
  --cluster-listen 127.0.0.1:7481 --cluster-advertise https://127.0.0.1:7481 \
  > .wasmkeep/cluster/a.log 2>&1 &
echo $! > .wasmkeep/cluster/a.pid
wasmkeep serve --app demo/shop --bucket s3://demo --node-id b \
  --data-dir .wasmkeep/cluster/b --listen 127.0.0.1:8082 --advertise http://127.0.0.1:8082 \
  --cluster-listen 127.0.0.1:7482 --cluster-advertise https://127.0.0.1:7482 \
  > .wasmkeep/cluster/b.log 2>&1 &
echo $! > .wasmkeep/cluster/b.pid
wasmkeep serve --app demo/shop --bucket s3://demo --node-id c \
  --data-dir .wasmkeep/cluster/c --listen 127.0.0.1:8083 --advertise http://127.0.0.1:8083 \
  --cluster-listen 127.0.0.1:7483 --cluster-advertise https://127.0.0.1:7483 \
  > .wasmkeep/cluster/c.log 2>&1 &
echo $! > .wasmkeep/cluster/c.pid
```

Wait until all three are ready:

<!-- test: wait-ready -->
```bash
for port in 8081 8082 8083; do
  until curl -sf -o /dev/null localhost:$port/_wasmkeep/ready; do sleep 1; done
  echo "$port ready"
done
```

This takes a little over 15 seconds. Each node first checks that no other
process uses its id. The logs are in `.wasmkeep/cluster/`.

## 6. Call one actor through any node

<!-- test: first-post -->
```bash
curl -i -X POST localhost:8081/actor/counter/alice
```

```text
HTTP/1.1 200 OK
content-type: text/plain
x-wasmkeep-node: a
...

1
```

`x-wasmkeep-node` is the node that runs the actor. Now use the other two:

<!-- test: other-nodes -->
```bash
curl -X POST localhost:8082/actor/counter/alice
# 2
curl -X POST localhost:8083/actor/counter/alice
# 3
curl -si localhost:8083/actor/counter/alice | grep -i x-wasmkeep-node
# x-wasmkeep-node: a
```

There is one `alice`, on `a`. The other nodes forward your requests to it.

## 7. Read the cluster status

<!-- test: status -->
```bash
wasmkeep cluster status --bucket s3://demo
```

```text
Cluster s3://demo (live: heartbeat within 10.0s)

NODE  LIVE  AGE   STATE    ACTORS  SOCKETS  EV/MIN  FRONT/MIN  FILL  AWAY  VERSION  APP        ADDRESS                CLUSTER ADDRESS         TLS     WORDS
a     yes   2.0s  serving  1       0        -       -          0.1%  0     0.30.0   demo/shop  http://127.0.0.1:8081  https://127.0.0.1:7481  pinned  take front handoff ends flush ...
b     yes   2.0s  serving  0       0        -       -          0.0%  0     0.30.0   demo/shop  http://127.0.0.1:8082  https://127.0.0.1:7482  pinned  take front handoff ends flush ...
c     yes   1.9s  serving  0       0        -       -          0.0%  0     0.30.0   demo/shop  http://127.0.0.1:8083  https://127.0.0.1:7483  pinned  take front handoff ends flush ...

APP        DEPLOYED VERSION  SEQ  ACTORS  FRONT  FORMAT  REBALANCE
demo/shop  469fcd8d39aa32f2  1    1       no     1       balanced

3 of 3 nodes live; TLS: 3 with a cluster listener, 0 plain; version: 0.30.0
upgrade of demo/shop: floor 0.30, one version: every live node runs 0.30
```

| Column | Meaning |
| --- | --- |
| `LIVE`, `AGE` | Whether the node reported to the bucket lately, and how long ago |
| `STATE` | `serving`, `draining` or `drained`. `-` for a node that is not live |
| `ACTORS`, `SOCKETS` | Actors in memory and open WebSockets, up to 3 seconds old |
| `EV/MIN`, `FRONT/MIN` | Events and front requests per minute. `-` in the first minute |
| `TLS` | `pinned`: the other nodes know its certificate |

The command reads only the bucket, so it works when no node answers. It exits
with 1 when no node is live. `--json` is for scripts
([more](../operate/cluster-operations.md#checking-a-cluster)).

## 8. Kill a node

Touch `alice`, then kill its node at once. An actor that is idle for 30 seconds
leaves its node, and then you would see nothing.

<!-- test: kill -->
```bash
curl -X POST localhost:8081/actor/counter/alice
# 4
kill -9 $(cat .wasmkeep/cluster/a.pid)
```

Try to add one through `b`:

<!-- test: post-after-kill -->
```bash
curl -i -X POST localhost:8082/actor/counter/alice
```

```text
HTTP/1.1 503 Service Unavailable
retry-after: 1
...

the actor's node did not answer; retry
```

No other node may run `alice` yet: `a` could still be alive, only slow. The
`POST` did not run, so you can send it again. A `GET` waits instead of failing:

<!-- test: get-after-kill -->
```bash
time curl -si localhost:8082/actor/counter/alice | grep -iE '^x-wasmkeep-node|^[0-9]'
```

```text
x-wasmkeep-node: b
4
```

After about 15 seconds, `b` or `c` answers `4`. The value survived. Now the new
node takes writes:

<!-- test: post-after-failover -->
```bash
curl -X POST localhost:8083/actor/counter/alice
# 5
wasmkeep cluster status --bucket s3://demo
```

In the status, `a` is `no (fenced)`: another node took its actors.
[When a server dies](../operate/failover-and-scaling.md) says what clients see
meanwhile.

## 9. Restart it

<!-- test: restart-a -->
```bash
wasmkeep serve --app demo/shop --bucket s3://demo --node-id a \
  --data-dir .wasmkeep/cluster/a --listen 127.0.0.1:8081 --advertise http://127.0.0.1:8081 \
  --cluster-listen 127.0.0.1:7481 --cluster-advertise https://127.0.0.1:7481 \
  > .wasmkeep/cluster/a.log 2>&1 &
echo $! > .wasmkeep/cluster/a.pid
until curl -sf -o /dev/null localhost:8081/_wasmkeep/ready; do sleep 1; done
```

`a` takes new actors. `alice` stays where it is:

<!-- test: after-restart -->
```bash
curl -si -X POST localhost:8081/actor/counter/bob | grep -iE '^x-wasmkeep-node|^[0-9]'
# x-wasmkeep-node: a
# 1
curl -si localhost:8081/actor/counter/alice | grep -iE '^x-wasmkeep-node|^[0-9]'
# x-wasmkeep-node: b   (or c, whichever took it over)
# 5
```

## 10. Drain a node

Before you take a node out, drain it. It gives its actors to the others and
still forwards requests. `a` holds `bob`:

<!-- test: drain -->
```bash
wasmkeep cluster drain a --bucket s3://demo
```

```text
Asked a to drain; it reports `draining`, then `drained` once its actors are handed over (a node with few actors may go straight to `drained`; see `wasmkeep cluster status`).
```

<!-- test: wait-drained -->
```bash
until wasmkeep cluster status --bucket s3://demo | grep -q '^a .* drained '; do sleep 1; done
wasmkeep cluster status --bucket s3://demo
```

```text
NODE  LIVE  AGE    STATE    ACTORS  ...
a     yes   1.2s   drained  0       ...
```

`bob` moved, with its value:

<!-- test: after-drain -->
```bash
curl -si localhost:8081/actor/counter/bob | grep -iE '^x-wasmkeep-node|^[0-9]'
# x-wasmkeep-node: b   (or c)
# 1
```

Now you can stop `a`:

<!-- test: stop-drained -->
```bash
kill $(cat .wasmkeep/cluster/a.pid)
```

A few seconds later, the status shows `no (released)`: a clean stop.

<!-- test: status-after-stop -->
```bash
wasmkeep cluster status --bucket s3://demo
```

To keep a drained node instead, let it take actors again with
`wasmkeep cluster undrain a --bucket s3://demo`.

## 11. Clean up

<!-- test: cleanup -->
```bash
kill $(cat .wasmkeep/cluster/b.pid) $(cat .wasmkeep/cluster/c.pid) $(cat .wasmkeep/cluster/moto.pid)
wait
rm -rf .wasmkeep/cluster
```

This also removes the bucket, which was only in memory.

## Next

- [Three nodes](three-nodes.md): the same on real servers.
- [Checklist for production](going-to-production.md).
- [How a cluster works](../operate/cluster.md).
