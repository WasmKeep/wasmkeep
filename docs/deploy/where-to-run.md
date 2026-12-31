# Where to run it

Run WasmKeep on a virtual machine or a dedicated server with Linux and a local
disk. For most projects, one small VPS is enough: start with
[One server](single-node.md).

| Option | Good | Bad | Use it for |
| --- | --- | --- | --- |
| **Virtual machine** | Easy to create, resize and snapshot. Often has a private network | Other customers can slow it down. Network disks make each write slower: choose a local NVMe disk or a fast volume | The default, from one VPS to three nodes |
| **Dedicated server** | Best price for the speed. A fast, steady local disk | You handle broken hardware. Slower to resize | Production on a budget, clusters of three or more |
| **Container** (Docker, Compose, Kubernetes) | The same package everywhere. We have an image and a [three-node example](../../deploy/compose/README.md) | More to set up: see [secret files](#secret-files-in-a-container) | Teams that already use containers |
| **Serverless containers** (Cloud Run, Fargate, Lambda) | No servers to manage | They stop when idle, which stops your actors. They have no stable identity, and WebSockets and alarms do not work well | Not recommended |

A container does not protect you from hostile code. Run only code you trust
([security](../reference/security.md)).

## What every machine needs

- **A local disk for `--data-dir`**: NVMe or a fast volume. Never use a
  container's overlay filesystem or a network file system. SQLite needs local
  locks and `fsync`.
- **A backup.** On one server without a bucket, the disk *is* the database:
  [take snapshots](single-node.md#6-take-snapshots). In a cluster, the bucket
  holds the data.
- **Many open files**: `LimitNOFILE=65536` with systemd, `--ulimit nofile=65536`
  with Docker. Each actor in memory holds three
  ([more](../operate/monitoring.md#open-files)).
- **No limit on virtual memory**: do not set `LimitAS`, `ulimit -v` or
  `MemoryDenyWriteExecute`. A limit on real memory (cgroups) is fine.

In a cluster, also:

- **One fixed `--node-id` for each machine.** On Kubernetes, use a StatefulSet.
- **A private network between the nodes**
  ([load balancer and firewall](front-door.md)).
- **The same region as the bucket.** Each durable write waits for the bucket: 54
  ms from next to it, 587 ms from a distant desktop, in
  [our tests](../about/benchmarks.md#three-nodes-against-a-real-bucket).

You do not need to change the system's setting for transparent huge pages.
WasmKeep turns them off for itself.

## Secret files in a container

The node refuses a secret file that too many people can read. This applies to
the files of `--connection`, `--env`, `--front-env` and `--secrets-key`
([the rule](../reference/security.md#configuration-and-secrets)).

**Kubernetes and Docker Swarm mount secrets readable by everyone, so the node
refuses to start.** You cannot fix this from inside the container. Set the mode
where you mount the secret. The image runs as user and group 65532.

On Kubernetes, set `fsGroup` and `defaultMode`:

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

On Docker Swarm, set `gid` and `mode`:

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

These two follow the documentation of Kubernetes and Docker. We have not run
them on a cluster.

| Where | What to do |
| --- | --- |
| Docker Compose without Swarm | It keeps the owner and mode of the host's file: `sudo chown root:65532 FILE && sudo chmod 640 FILE` on the host |
| systemd | `LoadCredential=` gives a file that only the service can read, which is accepted |
| A file on a host, owned by the service | `chmod 600 FILE` |
| A file on a host, owned by root | `chown root:GROUP FILE && chmod 640 FILE`, with the service's group |

To see the mode and owner of a file: `stat -L -c '%a %U:%G %n' FILE`.

**Protect the secrets key most.** It opens the secrets of every app that uses
it.

- Put it in a secret of its own, mounted only in the server's container. An
  `fsGroup` applies to every container of the pod.
- Many images use the group 65532. If you mount the key from the host, keep it
  in a directory that only root can enter.
