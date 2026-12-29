# Where to run it

WasmKeep is a long-lived process that keeps actors, leases, WebSockets and
timers in memory, writes many small transactions to local SQLite files,
holds three open files per resident actor, and reserves a large virtual
address space for its instance pool. That shapes where it runs well.

| Option | Pros | Cons | Use it for |
| --- | --- | --- | --- |
| **Dedicated server** (bare metal) | Best price per performance; local NVMe makes `fsync` fast and predictable; no noisy neighbours | You handle hardware failure and OS upkeep; slower to resize | Production on a budget, clusters of three or more, benchmarks you publish |
| **Virtual machine** | Easy to create, resize and snapshot; private networks built in | Noisy neighbours (our shared-VM benchmark runs vary by up to ±30%); network-attached disks add `fsync` latency: prefer instance-local NVMe or fast volumes | The default, from one VPS to a three-node cluster |
| **Container** (Docker, Compose, Kubernetes) | Reproducible packaging and rollout; a distroless image and a three-node Compose example in [`deploy/`](../../deploy/compose/README.md) | One more layer; see the rules below | Teams that standardise on containers |
| **Serverless containers** (Cloud Run, Fargate, Lambda) | No servers to manage | Scale-to-zero kills resident actors and drops leases; instances are ephemeral, with no stable node identity; CPU may be throttled between requests; WebSockets and alarms fight the model | Not recommended |

A container is packaging, not isolation: actors are already sandboxed by
WebAssembly. Isolating tenants who may be hostile needs a stronger tier
(a process or microVM per tenant), which WasmKeep does not have yet
([security model](../security.md)).

## Rules that apply everywhere

- **A real disk for `--data-dir`**: local NVMe or a fast volume; never a
  container's overlay filesystem or a network file system (SQLite relies
  on local locking and `fsync`).
- **Open files**: give the process a high limit (`LimitNOFILE=65536` with
  systemd, `--ulimit nofile=65536` with Docker). WasmKeep raises its soft
  limit to the hard one and caps resident actors to fit
  ([monitoring](../monitoring.md#open-files)).
- **Virtual memory**: no `LimitAS` or `ulimit -v`; do not use
  `MemoryDenyWriteExecute` (Wasmtime maps compiled code executable). A
  memory limit on resident memory (cgroups) is fine.
- **Transparent huge pages** need nothing: WasmKeep turns them off for
  its own process on Linux, which halves memory per actor where the
  kernel sets them to `always` ([monitoring](../monitoring.md#memory)).
  Leave the system setting alone for other software on the machine.
- **A stable node identity** in a cluster: one `--node-id` per machine (a
  StatefulSet on Kubernetes).
- **A private network** between nodes, in the same region as the bucket;
  only the load balancer reaches them ([front door](front-door.md)).
- **Local disk durability**: on one node, the local disk *is* the
  database, so back it up ([one server](single-node.md#6-take-snapshots));
  in a cluster the bucket is the source of truth and a node's disk can be
  lost.

## Secret files in a container

The files given to `--connection`, `--env`, `--front-env` and `--secrets-key` hold secrets,
and the node checks who can open them ([security](../security.md#configuration-and-secrets)).
On a host, check each file with `stat -L -c '%a %U:%G %n' FILE`.
For a service-owned file use `chmod 600 FILE`. For a root-owned file use
`chown root:GROUP FILE && chmod 640 FILE` with the service's group.

The way Kubernetes and Docker Swarm mount a secret by default fails that
check: root's, and readable by everyone (`0644`, `0444`). The node
then refuses to start. The
mode cannot be changed from inside the container:
set it where the secret is mounted, readable by the server's group. The
image runs as user and group 65532; the error gives the group of the
running server, if you changed it.

Kubernetes, in the pod's spec (`fsGroup` makes the files the group's;
without it, the server cannot open a `0440` file of root's):

```yaml
spec:
  securityContext:
    fsGroup: 65532
  containers:
    - name: wasmkeep
      # ... --connection main=/etc/wasmkeep/connections/main.url
      volumeMounts:
        - name: connections
          mountPath: /etc/wasmkeep/connections
          readOnly: true
  volumes:
    - name: connections
      secret:
        secretName: wasmkeep-connections   # a key named main.url
        defaultMode: 0440
```

Docker Swarm, in the service (`docker stack deploy`):

```yaml
services:
  wasmkeep:
    # ... --connection main=/etc/wasmkeep/main.url
    secrets:
      - source: main_url
        target: /etc/wasmkeep/main.url
        gid: "65532"
        mode: 0440
```

Docker Compose without Swarm mounts the host's file with the host's owner
and mode, whatever the service says: `sudo chown root:65532 FILE && sudo
chmod 640 FILE` on the host. systemd's `LoadCredential=` gives a file only
the service can read, which passes.

These settings follow the documentation of Kubernetes and Docker; they were
not run on a cluster.

The secrets key (`--secrets-key`) is mounted the same way. The key opens the secrets of
every app sealed with it: give it a secret of its own, mounted in the
server's container only, since an `fsGroup` is every container's in the pod.
65532 is the group of many images that do not run as root: on a host that
bind-mounts the key, any process with that group that can reach the file
reads it, so keep the file in a directory only root can enter.

## What is measured so far

The numbers in [Benchmarks](../benchmarks.md) come from one workstation
and a shared cloud VM: good for comparing commits, languages and
runtimes, not for capacity claims. A three-node soak ran against R2 and OVHcloud Object Storage,
from a desktop and from three VPS next to the bucket
([results](../benchmarks.md#three-nodes-against-a-real-bucket)): nothing
lost over 36 kills in four runs, nor over 39 kills in a separate two-hour test
([results](../benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes)).
Put the nodes in the same region as the bucket: a
durable write waits for one PUT (54 ms next to it, 587 ms from a desktop
to R2), and a failover for a restore of many GETs. The suite has not
yet run on dedicated hardware.
