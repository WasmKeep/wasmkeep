# 0064. Operator limits per app

- Status: accepted, 2026-12-28

## Context

An app can change its own [client rules](0036-per-node-ingress-rate-limits.md)
on deploy. The operator needs a ceiling across clients. Even looking up
the owner of a new name costs a bucket read.

## Decision

In each `[[app]]` of the [node file](../reference/node-file.md), set
`requests-per-second` and `request-burst` together. Set
`actor-cpu-budget-ms` independently, up to `--cpu-budget-ms`.
All three take positive integers. Only the rate pair on a cluster node
needs a separate port with mutual TLS. A node with a `node-id` can receive
plaintext forwards on the public port even when it has no cluster port.
Without a `node-id` the server builds no cluster. It strips forward headers
and charges every public attempt. The CPU limit works in either mode.

Spend one token after routing to a tenant and app, before client rules,
owner or asset lookups and body reads. Count the attempt even if a later
check fails. This includes fronts, assets, direct actors, node links and
upgrades. Charge each channel subscription too. Skip other frames, probes,
verified forwards, actor calls and alarms. A move never charges a second
token. The signed bit still records only admission by client rules.

Return HTTP 429 with `Retry-After` rounded up to whole seconds. For a
subscription send `refused` with status 429 and that wait in `a`.
Apply the actor budget per event where it runs, including calls and
alarms. Keep the front budget and the answer on a CPU trap unchanged.

## Consequences

One bucket per app and process refills by monotonic time. It survives
deploys and app restarts. A new process starts full. A cluster total
would need agreement on shares or a round trip on admission.

A node without the keys keeps its old limits. Traffic entering there
can reach a capped owner without spending a token. Configure every node.
Older readers reject unknown keys. Remove them before a downgrade.
