# Upgrading to 0.18

0.18 is not released yet. This page collects what it changes for an
operator; the versions a rolling upgrade can start from are added with the
release. The previous page is [upgrading to 0.17](upgrading-to-0.17.md).

## Connection files others can open are refused

**Check this before upgrading: a node that fails it does not start.** 0.18
refuses a `--connection` file, or a `[dev] connections` file of
`wasmkeep dev`, that other users can open, as `--env` files have been since
0.8. **Kubernetes and Docker Swarm mount a secret that way by default.**
With several apps in a [node file](../reference/node-file.md), the app whose
file fails does not start, and the others are served: **the node looks
healthy with that app missing** (below).

To find out, on every node:

- if it runs 0.17.5 or 0.17.6, search its log since its last start for
  `0.18 will refuse it`. The line names the file and the fix, which 0.17.6
  words for mounted secrets too;
- **0.17.4 and older say nothing.** Look at the mode and owner of each file:
  `stat -L -c '%a %U:%G %n' FILE`. It must be `600` or `400` and the
  server's user's, or `640` or `440` and another user's (root's), with the
  server's group.
  The image has no shell: look at the pod's or the service's definition
  instead. No `defaultMode` in Kubernetes, or no `mode` in Swarm, is refused.

For a file on the machine: `chmod 600 FILE` if the server's user owns it,
else `chown root:GROUP FILE && chmod 640 FILE`, with the server's group. For
Kubernetes, in the pod's spec (65532 is the image's user and group):

```yaml
spec:
  securityContext:
    fsGroup: 65532          # or the server cannot open the files
  volumes:
    - name: connections
      secret:
        secretName: wasmkeep-connections
        defaultMode: 0440
```

Swarm takes `gid: "65532"` and `mode: 0440` on the service's secret. The
whole of both, Compose and systemd are in
[secret files in a container](where-to-run.md#secret-files-in-a-container).
0.17 accepts these settings: apply them first, then upgrade one node and
see it ready before the next.

**With several apps in a node file, check each app.** `/_wasmkeep/ready`
answers for the app of the hostname it is asked with: 503 for the app that
did not start, 200 for the others; `/_wasmkeep/health` answers 200. The
metrics page of a 0.18 node tells about all of them at once, those without a
hostname included. After each node, before the next:

```bash
curl -s http://10.0.0.11:9100/metrics | grep -E '^wasmkeep_(app_up|ready)[{ ]'
```

Go on when every line ends in ` 1`:

```text
wasmkeep_app_up{tenant="acme",app="shop"} 1
wasmkeep_app_up{tenant="acme",app="blog"} 1
wasmkeep_ready 1
```

`wasmkeep_app_up` at 0 is an app that does not run, which `wasmkeep_ready`
does not show. The node's log says why, at each try: `the app's runtime did
not start`. The node tries again by itself, at most a minute apart, so once
the file is right it needs no restart. Without a metrics listener, ask
`/_wasmkeep/ready` with a hostname of each app:

```bash
for host in shop.example.com blog.example.com; do
  curl -s -o /dev/null -w "$host %{http_code}\n" -H "Host: $host" \
    http://10.0.0.11:8080/_wasmkeep/ready          # 200 for each
done
```

`wasmkeep dev` stops at a `[dev] connections` file made with the usual umask
(`0644`): `chmod 600 .connections.local`, or the name your project gives it.

A file given to `backup --to-env`, `--from-env` or `actor restore --from-env`
is only warned about, and may be 1 MiB at most.

## A secrets key mounted by Kubernetes

0.18 accepts a `--secrets-key` file owned by root that its group can only
read (`0440`, `0640`), which is how Kubernetes gives one to a server that is
not root ([secret files in a container](where-to-run.md#secret-files-in-a-container)).
A key that works today needs no change. **Change its owner or mode only once
every node runs 0.18 and you will not go back:** 0.17 refuses such a file
and does not start.

## Outbound HTTP to the node's own addresses

**Before upgrading, check whether your guests call a service on their own
node's machine through its public address.** Up to 0.17 they could; 0.18
refuses it, since that traffic passes no firewall in front of the machine
([security](../security.md)). The usual cases:

- the app's own public URL, when its name resolves to the node's machine (a
  reverse proxy on the same machine). Through a proxy, a load balancer or a
  CDN elsewhere, nothing changes;
- another site or API served by the same machine;
- a link to a [file](../files.md) of the app, or a presigned one to a
  bucket on the same machine, that a guest fetches itself.

Calls between actors (`actors.call`) and the node's own use of its bucket
are not concerned. Connections to databases and brokers keep their own
list, `--allow-connection`.

In the app, a request to a **name** that resolves only to the node's own
addresses fails as a name that does not resolve does (a DNS error), and one
to an address with `destination-ip-prohibited`. So look for the cause in
the node's log: the first refusal for each app and address is a warning,
with the name or address asked for and the value to add:

```text
outbound HTTP to "shop.example.com" refused: 203.0.113.10 is this node's own address; to let this app's guests reach every service on it, start the node with --allow-outbound 203.0.113.10 (in a node file, the app's allow-outbound = ["203.0.113.10"])
```

`--allow-outbound` with the same value is accepted by 0.17, where it
changes nothing for a public address, so it can be set before the upgrade.
A name with an IPv4 and an IPv6 address of the node's needs both allowed, one
value each: with one alone, the request goes to that one only, and fails if
nothing answers there.

The value opens every service on that address, on any port HTTP may use:
prefer `actors.call` for the app's own actors, and close the other services
with a firewall on the machine or by binding them to `127.0.0.1`.

In a cluster, each node refuses its own addresses only: give each node its
own, or all of them to every node.

## A table named `_wasmkeep`

The name `_wasmkeep` is reserved from 0.18, as names starting with
`_wasmkeep_` are. If an actor of yours has a table so named, it opens as
before and its rows can be read and written, but three statements that name
it are refused with `not-allowed`: `CREATE TABLE IF NOT EXISTS _wasmkeep`,
`ALTER TABLE _wasmkeep RENAME TO ...` and
`ALTER TABLE _wasmkeep RENAME COLUMN ...`. The first is often in `on-init`,
where a refusal keeps the actor from starting.

Give the table another name in a deploy before the upgrade, with
`ALTER TABLE _wasmkeep RENAME TO mine`. From 0.18, copy it instead, declaring
the new table as the old one was, since `CREATE TABLE ... AS SELECT` keeps
no key, default or index:

```sql
CREATE TABLE mine (id INTEGER PRIMARY KEY, value TEXT);  -- your columns
INSERT INTO mine SELECT * FROM _wasmkeep;
DROP TABLE _wasmkeep;
```
