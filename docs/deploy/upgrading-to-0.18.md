# Upgrading to 0.18

0.18 is not released yet. This page collects what it changes for an
operator; the versions a rolling upgrade can start from are added with the
release. The previous page is [upgrading to 0.17](upgrading-to-0.17.md).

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
