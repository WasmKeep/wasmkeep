# What it costs to run

WasmKeep has no fee. You pay for your servers, and, if you use a bucket, for its
storage and its requests.

**One server without a bucket** ([how](single-node.md)) costs the server, and
nothing else.

**With a bucket, requests are the part to look at.** Storage is small: each
actor's database and its last hour of changes. Requests come in two kinds, and
many providers charge the first about ten times more than the second:

- **writes**: PUT, and LIST at most providers;
- **reads**: GET.

## What asks for requests

| What | Requests |
| --- | --- |
| A durable write | 1 PUT (1.03 with the resends, [measured](../designing-for-hot-actors.md)) |
| An event that writes with plain `exec` | 1 PUT when the event ends. In a [batched class](../what-saved-means.md#opt-in-to-batched-plain-writes), one PUT can carry several events |
| A request that only reads, to an actor in memory | None |
| An actor that wakes, then goes back to sleep | At least 2 PUTs and 1 GET, for its ownership |
| A node with nothing to do | 1 PUT every 2 s to say that it is alive, and reads of the other nodes and of the app |

Several writes in one transaction, or in one event, are one PUT.

## A cluster with nothing to do

The nodes ask the bucket all the time, used or not. This is the floor of the
bill, for one app and a month of 30 days:

| | Writes (PUT and LIST) | Reads (GET) | At Amazon S3's prices | At Cloudflare R2's |
| --- | --- | --- | --- | --- |
| One node | 1.8 million | 3.0 million | about $10 | about $4 |
| Three nodes | 5.0 million | 14.6 million | about $31 | about $20 |

Each app more in the same processes adds a little more than the first one did.

The counts come from [the model of an idle
cluster](../cluster.md#what-an-idle-cluster-asks-of-the-bucket), for an app
finalized at 0.17 or later. For three nodes, a [measurement of
0.18.0](../benchmarks.md#bucket-requests-at-rest) agrees with it. It has no
actors: alarms, open sockets and actors that wake add to it.

## A cluster at work

Count the durable writes. At one a second, day and night, a month is 2.6 million
writes, so about 2.7 million PUTs: $13 more at Amazon S3's prices, $12 at
Cloudflare R2's.

To pay less:

- **choose a provider that does not charge requests**, near your servers;
- put the changes of one event in one transaction;
- use a [batched class](../what-saved-means.md#opt-in-to-batched-plain-writes)
  for many small writes that you can afford to lose;
- use one node, or no bucket, for what does not need more.

## Who charges for requests

Read on the providers' pages on 2026-12-24, in US dollars. Prices change: check
yours.

| Provider | Writes, per million | Reads, per million |
| --- | --- | --- |
| Amazon S3 Standard, us-east-1 ([prices](https://aws.amazon.com/s3/pricing/)) | $5.00 (PUT, LIST) | $0.40 |
| Cloudflare R2 ([prices](https://developers.cloudflare.com/r2/pricing/)) | $4.50 (PUT, LIST), after 1 million free | $0.36, after 10 million free |
| OVHcloud Object Storage ([page](https://www.ovhcloud.com/en/public-cloud/object-storage/)) | Free | Free |
| Hetzner Object Storage ([page](https://docs.hetzner.com/storage/object-storage/overview/)) | Free | Free |

Amazon's price for writes comes from other sites that quote it: its own page did
not show us that table. A provider in this list is not one we have tested: see
[what WasmKeep needs from a bucket](buckets.md). Traffic out of the provider's
network may cost too, so keep the bucket and the nodes in one region.

## See your own

`wasmkeep_bucket_requests_total` counts every request of a node by operation
([monitoring](../monitoring.md)). Watch it for a day and multiply.
