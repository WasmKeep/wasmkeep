# Checklist for production

Go through this list before real users depend on your cluster. Each item links
to the page that explains it. Do the steps in order, and check each one before
the next.

This list takes you from a cluster that works to one that you can rely on. We
test clusters by [killing nodes under
load](../about/benchmarks.md#three-nodes-against-a-real-bucket). Read the [known
gaps](../reference/security.md#known-gaps) first, and [where WasmKeep
stands](../../README.md#where-it-stands).

- [ ] [The bucket](#1-the-bucket) passes its check
- [ ] [The machines](#2-the-machines) are set up right
- [ ] [The nodes](#3-encryption-between-nodes) talk over TLS
- [ ] [The load balancer](#4-the-load-balancer) checks health and waits long
  enough
- [ ] [Secrets](#5-secrets) are in the bucket, and you have a copy of the key
- [ ] [A deploy and a rollback](#6-deploy-and-roll-back) worked
- [ ] [Alerts](#7-monitoring) reach someone
- [ ] [A backup](#8-backups) was restored once
- [ ] [The upgrade](#9-upgrades) is planned
- [ ] [A node](#10-take-one-node-out) was drained once

The commands use two variables. Set them in the shell that has the bucket's
credentials, and again after you practised:

```bash
export BUCKET=s3://acme-wasmkeep/prod APP=acme/shop
```

## Practise on your machine first

This is optional. You can try every command below on a local cluster. Do steps 1
to 3 of [Try three nodes on your machine](one-node-to-three.md), and stop before
its deploy. Then, from the clone's directory:

<!-- test: practice-setup -->
```bash
mkdir -p .wasmkeep/prod
cp examples/counter/target/wasm32-wasip2/release/counter.wasm .wasmkeep/prod/
cd .wasmkeep/prod
export BUCKET=s3://demo APP=demo/shop
wasmkeep secrets new-key --out secrets.key
wasmkeep deploy --app "$APP" --bucket "$BUCKET" --actor counter=counter.wasm
```

Start three nodes with a metrics page and the secrets key:

<!-- test: practice-nodes -->
```bash
i=0
for node in a b c; do
  i=$((i + 1))
  wasmkeep serve --app "$APP" --bucket "$BUCKET" --node-id $node \
    --data-dir $node --listen 127.0.0.1:808$i --advertise http://127.0.0.1:808$i \
    --cluster-listen 127.0.0.1:748$i --cluster-advertise https://127.0.0.1:748$i \
    --metrics-listen 127.0.0.1:910$((i - 1)) --secrets-key secrets.key \
    > $node.log 2>&1 &
  echo $! > $node.pid
done
for port in 8081 8082 8083; do
  until curl -sf -o /dev/null localhost:$port/_wasmkeep/ready; do sleep 1; done
done
curl -X POST localhost:8081/actor/counter/alice
# 1
```

## 1. The bucket

- [ ] It is in the same region as the nodes ([why](three-nodes.md#one-region)).
- [ ] The nodes have their own credentials: read, write, list and delete under
  the cluster's prefix, and nothing else
  ([by provider](buckets.md#connection-settings-by-provider)).
- [ ] No expiry rule touches `formats/`, and versioning is on
  ([rules](buckets.md#lifecycle-rules-and-versioning)).
- [ ] It passes the check. Run it on each node, because it also checks that
  machine's clock:

<!-- test: diagnose -->
```bash
wasmkeep cluster diagnose --bucket "$BUCKET"
```

```text
...
required behaviour observed by these checks (not a proof of safety)
```

**Any other last line stops you here**
([what it means](buckets.md#check-your-bucket)).

## 2. The machines

- [ ] `--data-dir` is on a real local disk, with many open files allowed
  ([what every machine needs](where-to-run.md#what-every-machine-needs)).
- [ ] Each machine has its own `--node-id`, and keeps it after a reinstall.
- [ ] The clocks are in sync (NTP).
- [ ] A node has 35 seconds to stop: `TimeoutStopSec=35`
  ([more](three-nodes.md#give-a-node-35-seconds-to-stop)).
- [ ] The firewall lets only the load balancer reach `--listen`, and only the
  other nodes reach `--cluster-listen` ([firewall](front-door.md#firewall)).

## 3. Encryption between nodes

- [ ] Every node is `pinned`:

<!-- test: status -->
```bash
wasmkeep cluster status --bucket "$BUCKET"
```

```text
NODE  LIVE  AGE   STATE    ACTORS  ...  CLUSTER ADDRESS         TLS     WORDS
a     yes   2.0s  serving  1       ...  https://127.0.0.1:7481  pinned  ...
b     yes   2.0s  serving  0       ...  https://127.0.0.1:7482  pinned  ...
c     yes   2.0s  serving  0       ...  https://127.0.0.1:7483  pinned  ...

3 of 3 nodes live; TLS: 3 with a cluster listener, 0 plain; ...
```

There must be no `warning:` line. If a node shows `plain`,
[move it to TLS](three-nodes.md#move-from-plain-http-between-nodes-to-tls).

## 4. The load balancer

[Load balancer and firewall](front-door.md) has full configurations.

- [ ] It serves HTTPS, and renews its certificate.
- [ ] It checks `GET /_wasmkeep/ready`, not `/_wasmkeep/health`.
- [ ] It waits 60 seconds or more for a node's answer, and more than 30 seconds
  on an idle WebSocket.
- [ ] It passes the client's `Host` and the scheme, and replaces
  `X-Forwarded-For`. Without this, your app builds wrong links and trusts wrong
  addresses. With nginx:

  ```nginx
  proxy_set_header Host $host;                       # the client's, not the upstream's name
  proxy_set_header X-Forwarded-Proto $scheme;
  proxy_set_header X-Forwarded-For $remote_addr;     # replace, never append
  ```

- [ ] The nodes run with `--max-queued-bytes-per-client 0`. Otherwise all your
  WebSocket clients share the limit of one
  ([why](../reference/socket-limits.md#queued-bytes)).
- [ ] [A WAF or rate limits](front-door.md#waf-and-rate-limits), if you want
  them.
- [ ] Your app answers from outside:

  ```bash
  curl -si -X POST https://actors.example.com/actor/counter/alice | grep -iE '^HTTP|^x-wasmkeep-node'
  ```

## 5. Secrets

- [ ] You have one secrets key, on every node, with mode 0600
  ([secrets in the bucket](deploying.md#secrets-in-the-bucket)).
- [ ] **You have a copy of it, away from the bucket and from the backups.** If
  you lose it, you must set every secret again. **If the app is
  [encrypted](encrypting-an-app.md), you lose its data for good.**
- [ ] Every node runs with `--secrets-key`.
- [ ] Each secret is set, from a file or a pipe. For practice, make two values:

<!-- test: secret-files -->
```bash
echo practice-token > admin-token.txt
echo practice-session-key > session-key.txt
```

<!-- test: secrets-set -->
```bash
wasmkeep secrets set --bucket "$BUCKET" --app "$APP" --key secrets.key \
  --class counter ADMIN_TOKEN < admin-token.txt
wasmkeep secrets set --bucket "$BUCKET" --app "$APP" --key secrets.key \
  --front SESSION_KEY < session-key.txt
wasmkeep secrets list --bucket "$BUCKET" --app "$APP" --key secrets.key
```

```text
Set 1 secret(s) for demo/shop: seq 1.
Set 1 secret(s) for demo/shop: seq 2.
demo/shop: seq 2
  _front (the front): SESSION_KEY
  counter: ADMIN_TOKEN
```

- [ ] The files that held the values are deleted.

## 6. Deploy and roll back

- [ ] You deploy from one place, a CI job ([GitHub Actions](from-github.md)) or
  one machine. Never copy components to the nodes.
- [ ] Each class names the secrets that it needs. Without them, it answers 503.

**The next two commands are for the practice cluster.** `--actor` removes every
class that it does not name. For your own app, put
[`requires`](../reference/project-file.md) in its `wasmkeep.toml`, and deploy
from its directory:

<!-- test: deploy -->
```bash
wasmkeep deploy --app "$APP" --bucket "$BUCKET" --actor counter=counter.wasm \
  --requires counter=ADMIN_TOKEN
```

```text
  requires counter: ADMIN_TOKEN now required
demo/shop: version 1ce5b445d3fa0b38 is current (deploy 2)
```

- [ ] You rolled back once, before you need it
  ([more](deploying.md#go-back-to-the-version-before)):

<!-- test: rollback -->
```bash
wasmkeep deploy --app "$APP" --bucket "$BUCKET" --rollback
```

```text
rolling back demo/shop to 7973128b9d723db8:
  requires counter: ADMIN_TOKEN no longer required
rolled back demo/shop: 1ce5b445d3fa0b38 -> 7973128b9d723db8 (deploy 3), as version c40a6e2b815f97d3
```

## 7. Monitoring

- [ ] Each node has `--metrics-listen` on a private address, and your Prometheus
  reads it in a job named `wasmkeep`
  ([metrics](../operate/monitoring.md#metrics)). On a node:

<!-- test: metrics -->
```bash
curl -s 127.0.0.1:9100/metrics | grep -E '^wasmkeep_(ready|admission_refused_total|bucket_requests_total)'
```

```text
wasmkeep_ready 1
...
wasmkeep_bucket_requests_total{operation="get",status="error",family="nodes"} 0
...
wasmkeep_admission_refused_total{reason="capacity"} 0
```

- [ ] The [alert rules](../../deploy/prometheus/alerts.yml) are loaded, and
  `promtool check rules` accepts them
  ([alerts](../operate/monitoring.md#alerts-worth-having)). Adjust the numbers
  to your traffic.
- [ ] The [Grafana dashboard](../../deploy/grafana/wasmkeep.json) is imported.
- [ ] Someone is called for these:

| Alert | What it means |
| --- | --- |
| `WasmKeepNodeNotReady`, `WasmKeepNodeDown` | A node is out: stopping, cut off from the bucket, out of disk, or down |
| `WasmKeepBucketErrors`, `WasmKeepNodeLeaseWriteFailing` | The bucket refuses or does not answer. The node can lose its actors |
| `WasmKeepFailoverWaitsFailed` | A node died, and some callers got a 503 |
| `WasmKeepAdmissionRefused` | Requests are refused: the node is full, or serves another app |
| `WasmKeepAdmissionUnavailable` | A required secret is missing, or a node cannot open the secrets |

- [ ] You saw one alert arrive. At a quiet hour, stop a node and wait for
  `WasmKeepNodeDown` after a minute. Then start the node again.

## 8. Backups

- [ ] `wasmkeep backup create` runs on a schedule, on a machine that is not a
  node. It writes to a bucket in another account or at another provider, with
  credentials that the nodes do not have
  ([how](../operate/backup-and-restore.md)):

  ```bash
  wasmkeep backup create --bucket "$BUCKET" --app "$APP" \
    --to s3://archive/prod --to-env backup.env
  ```

- [ ] `wasmkeep backup verify` checks each backup, and `wasmkeep backup prune`
  removes old ones.
- [ ] The copy of the secrets key is not in the bucket or in the archive.
- [ ] **You restored a backup once,** into an empty prefix of a scratch bucket.
  Use the same app name, or the secrets do not open. Do it again after each
  upgrade
  ([a restore drill](../operate/backup-and-restore.md#check-that-a-backup-can-be-restored)).
  **Start the node on the copy with `--no-alarms`, on a machine that reaches
  only the bucket.** Otherwise it sends what the real app sends.
- [ ] You wrote down how long the restore took.

With `writes = "peer-held"`, a node can hold confirmed writes that the bucket
does not have yet. Read
[how to replace such a node](../build/what-saved-means.md#peer-held-writes).

## 9. Upgrades

- [ ] You read [Upgrading WasmKeep](../operate/upgrading.md): what you can do
  one node at a time, and what needs a stop.
- [ ] You make a backup before each upgrade.
- [ ] You know the way back. **You can go back until
  `wasmkeep cluster upgrade finalize`, and not after it.** Create no new app in
  between.
- [ ] If the upgrade stops the cluster, you planned a time for it, without
  deploys or changes of secrets.

## 10. Take one node out

- [ ] You drained a node once. Do this before each work on a machine. Drain one
  node at a time.

<!-- test: drain -->
```bash
wasmkeep cluster drain a --bucket "$BUCKET"
until wasmkeep cluster status --bucket "$BUCKET" | grep -q '^a .* drained '; do sleep 1; done
```

```text
Asked a to drain; it reports `draining`, then `drained` once its actors are handed over (a node with few actors may go straight to `drained`; see `wasmkeep cluster status`).
```

Stop it (`sudo systemctl stop wasmkeep`), do the work, and start it. Then let it
take actors again:

<!-- test: undrain -->
```bash
wasmkeep cluster undrain a --bucket "$BUCKET"
```

```text
Withdrew the drain request for a.
```

`cluster status` shows it as `serving` within a few seconds. A drained node
still says that it is ready, and forwards requests. If it says `stuck`, no other
node can take its actors
([more](../operate/cluster-operations.md#draining-a-node)).

## Clean up the practice cluster

<!-- test: cleanup -->
```bash
kill $(cat a.pid b.pid c.pid) $(cat ../cluster/moto.pid)
wait
cd ../..
rm -rf .wasmkeep/prod .wasmkeep/cluster
```

## The first week

| Look at | Why |
| --- | --- |
| `wasmkeep cluster status`, each day | Every node live, one version, no warning. It exits with 1 when no node is live |
| `wasmkeep_durable_write_seconds` | How fast your bucket is |
| `wasmkeep_bucket_requests_total` | Compare it with the bucket's bill |
| `wasmkeep_history_collect_failures_total` | If it rises, the bucket refuses deletes and grows |
| Actors in memory, [open files](../operate/monitoring.md#open-files), [memory](../operate/monitoring.md#memory) | `capacity` refusals mean that a node is full |
| `wasmkeep_events_total{outcome="failed"}` | After each deploy. The node's log has [what actors print](../operate/monitoring.md#what-actors-print) |
| `wasmkeep_failovers_total`, `wasmkeep_node_fences_total` | A node died or lost the bucket. Its log says why |
