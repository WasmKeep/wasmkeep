# What it costs

WasmKeep is free. You pay for your servers and, if you use a bucket, for its
storage and its requests. **One server [without a bucket](single-node.md) costs
only the server.**

## The bucket's bill

For one app and 30 days, in US dollars:

| | Writes | Reads | Amazon S3 | Cloudflare R2 |
| --- | --- | --- | --- | --- |
| One node, nothing to do | 1.8 million | 3.0 million | about $10 | about $4 |
| Three nodes, nothing to do | 5.0 million | 14.6 million | about $31 | about $20 |
| Each durable write per second, day and night | 2.7 million | | $13 more | $12 more |

Nodes ask the bucket all the time, even when nobody uses the app. These numbers
come from
[our model of an idle cluster](../operate/cluster.md#what-an-idle-cluster-asks-of-the-bucket),
without actors. Alarms, open sockets and actors that wake add to it. Each
further app on the same nodes adds a little less than the first one.

Storage is small: each actor's database, its last hour of changes, and your
app's files.

## Prices of requests

Providers count two kinds. **Writes** are PUT, and LIST at most providers.
**Reads** are GET. We read these prices on 2026-12-24. Check yours, they change.

| Provider | Writes, per million | Reads, per million |
| --- | --- | --- |
| Amazon S3 Standard, us-east-1 ([prices](https://aws.amazon.com/s3/pricing/)) | $5.00 | $0.40 |
| Cloudflare R2 ([prices](https://developers.cloudflare.com/r2/pricing/)) | $4.50, after 1 million free | $0.36, after 10 million free |
| OVHcloud Object Storage ([page](https://www.ovhcloud.com/en/public-cloud/object-storage/)) | Free | Free |
| Hetzner Object Storage ([page](https://docs.hetzner.com/storage/object-storage/overview/)) | Free | Free |

- Amazon's price for writes comes from other sites that quote it. We could not
  see it on Amazon's own page.
- We have not tested every provider here: [check your bucket](buckets.md).
- Traffic out of the provider's network can cost too. Keep the bucket and the
  nodes in one region.

## Pay less

- Choose a provider that does not charge for requests.
- Put the changes of one event in one transaction: they are one PUT.
- Use a [batched class](../build/what-saved-means.md#batched-writes) for many
  small writes that you can afford to lose.
- Use one node, or no bucket, if you do not need more.

## What makes requests

| What | Requests |
| --- | --- |
| A durable write | 1 PUT (1.03 with retries, [measured](../build/hot-actors.md)) |
| An event with plain writes | 1 PUT at its end. In a batched class, one PUT can carry several events |
| A read from an actor in memory | None |
| An actor that wakes, then sleeps again | At least 2 PUTs and 1 GET |
| A node with nothing to do | 1 PUT every 2 seconds, and reads of the other nodes and the app |

To see your own, watch `wasmkeep_bucket_requests_total` for a day and multiply
([monitoring](../operate/monitoring.md#numbers-to-watch)).
