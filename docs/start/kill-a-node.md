# Kill a node, keep the data

Run your app on three nodes, kill the one that holds your data, and see the data
come back on another one. Then back it up and restore it somewhere else. All of
it runs on your machine, in about ten minutes.

<img class="moving" src="../images/kill-a-node.svg" alt="Three nodes run actors, each with its own database, and each write goes to the shared bucket before its user gets an answer. Node a is killed. The others wait until it is certain to have stopped. Then its actors, alice and bob, start again on nodes b and c with every saved write, about 16 seconds after the kill." width="960">

Do the [Quickstart](quickstart.md) first and stop `wasmkeep dev`. Stay in the
directory `hits`. You also need [uv](https://docs.astral.sh/uv/) or `pip`.

## 1. Start a bucket

Nodes share an S3 bucket. Here it is [moto](https://github.com/getmoto/moto), a
test server that keeps its buckets in memory. With uv:

<!-- test: moto-uvx -->
```bash
mkdir -p .wasmkeep/cluster
uvx --from 'moto[server]==5.2.5' moto_server -p 9000 > .wasmkeep/cluster/moto.log 2>&1 &
echo $! > .wasmkeep/cluster/moto.pid
```

Or with pip, install it once (`pip install 'moto[server]==5.2.5'`), then:

<!-- test: moto-pip -->
```bash
mkdir -p .wasmkeep/cluster
moto_server -p 9000 > .wasmkeep/cluster/moto.log 2>&1 &
echo $! > .wasmkeep/cluster/moto.pid
```

## 2. Deploy the app

Make three buckets, one for the cluster and two for the backup. Then deploy:

<!-- test: deploy -->
```bash
curl -fs --retry 60 --retry-delay 1 --retry-connrefused -o /dev/null localhost:9000/moto-api/
for bucket in hits hits-backup hits-restored; do
  curl -X PUT -H 'Content-Length: 0' localhost:9000/$bucket
done
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
wasmkeep deploy --bucket s3://hits
```

## 3. Start three nodes

Each has a port for clients and a port for the other nodes:

<!-- test: nodes -->
```bash
node() {  # node NAME PORT CLUSTER_PORT BUCKET
  wasmkeep serve --app my-team/hits --bucket "s3://$4" --node-id "$1" \
    --data-dir ".wasmkeep/cluster/$1" --listen "127.0.0.1:$2" --advertise "http://127.0.0.1:$2" \
    --cluster-listen "127.0.0.1:$3" --cluster-advertise "https://127.0.0.1:$3" \
    > ".wasmkeep/cluster/$1.log" 2>&1 &
  echo $! > ".wasmkeep/cluster/$1.pid"
}
node a 8081 7481 hits
node b 8082 7482 hits
node c 8083 7483 hits
for port in 8081 8082 8083; do
  curl -fs --retry 60 --retry-delay 1 --retry-connrefused localhost:$port/_wasmkeep/ready
done
```

After about 15 seconds you see `ready` three times. If not, look at the end of
`.wasmkeep/cluster/a.log`. The cluster starts empty: `wasmkeep dev` keeps its
own data.

You can ask any node for any actor. `x-wasmkeep-node` names the one that runs
it:

<!-- test: cluster-ids -->
```bash
curl -d hit-1 localhost:8081/actor/counter/alice      # 1: hit-1
curl -i -d hit-2 localhost:8082/actor/counter/alice   # x-wasmkeep-node: a, then 2: hit-1, hit-2
```

## 4. Kill the node that holds it

Kill node `a`, and send a hit through node `b` at once:

<!-- test: kill -->
```bash
kill -9 $(cat .wasmkeep/cluster/a.pid)
curl -i -d hit-3 localhost:8082/actor/counter/alice
```

```text
HTTP/1.1 503 Service Unavailable
x-wasmkeep-outcome: unknown
...

the actor's node did not answer; the request may have run
```

Did `hit-3` count? Node `b` cannot know, because `a` died with the request. If
the request was not sent yet, the answer ends with `retry` instead. The ID makes
it safe to send again:

<!-- test: retry -->
```bash
time curl -fs --retry 60 --retry-delay 1 -d hit-3 localhost:8082/actor/counter/alice
```

```text
3: hit-1, hit-2, hit-3
```

It takes about 15 seconds, plus the time to restore the database from the
bucket. No other node may run `alice` until it is certain that `a` no longer
does. Both earlier hits are there, and `hit-3` counts once.

## 5. Back up, and restore somewhere else

The nodes keep running:

<!-- test: backup -->
```bash
wasmkeep backup create --app my-team/hits --bucket s3://hits --to s3://hits-backup
wasmkeep backup verify --from s3://hits-backup
```

Restore into an empty bucket, and start a node there:

<!-- test: restore -->
```bash
wasmkeep backup restore --from s3://hits-backup --app my-team/hits --bucket s3://hits-restored
node restored 8084 7484 hits-restored
curl -fs --retry 60 --retry-delay 1 --retry-connrefused localhost:8084/_wasmkeep/ready
curl localhost:8084/actor/counter/alice   # 3: hit-1, hit-2, hit-3
```

The backup has the code too, so the app runs at once. For a real app, keep the
backup in another account. See [Back up and
restore](../operate/backup-and-restore.md).

## 6. Clean up

<!-- test: cleanup -->
```bash
for name in b c restored moto; do kill $(cat .wasmkeep/cluster/$name.pid); done
wait
rm -rf .wasmkeep/cluster
```

moto kept the buckets in memory, so they are gone too.

## Next

- [When a server dies, and how it scales](../operate/failover-and-scaling.md):
  what your callers see, with measured times.
- [Three nodes](../deploy/three-nodes.md), on real machines.
- [Try three nodes on your machine](../deploy/one-node-to-three.md): status, a
  restart and a drain.
- [Checklist for production](../deploy/going-to-production.md).
