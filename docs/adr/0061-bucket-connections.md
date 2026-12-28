# 0061. Prefer fast bucket connections

- Status: proposed for 0.26
- [Bucket settings](../deploy/buckets.md#connection-choice)
- [Issue 1153](https://github.com/WasmKeep/wasmkeep/issues/1153)

## Context

Two connections to the same address can keep answering at different
speeds. The last one to finish a group of requests can get all the work
that follows. A single IP address or a time per store call cannot tell
the connections apart. A store call can include retries and pages.

## Decision

Choose a connection inside the cluster bucket's HTTP client. Use the
same transport for the node, commands, backups and test kit. Leave the
app's own S3 connector alone. It has its own access policy.

In object_store 0.14.2, `client/http/connection.rs` gives an
`HttpConnector` the store's `ClientOptions`. Its `HttpService` gets a
signed request for one attempt. Keep the attempt observer around this
service. Pass the request once to `ReqwestConnector` and return its
answer or error. The store still decides whether to retry. In particular
the client with zero retries must never replay a conditional write or
delete after a lost answer.

In hyper-util 0.1.21, `client/legacy/pool.rs` takes the last idle
HTTP/1 connection in `IdlePopper::pop`. There is no public choice of
socket. But `client/legacy/client.rs` copies connection information
into the response. The TCP connector includes both socket addresses
in `HttpInfo`. In reqwest 0.13.5, `async_impl/response.rs` preserves
these extensions on conversion to an HTTP response. This tells us
which connection answered, too late to choose it for that request.

## Lanes and overflow

Keep the plain shared client for overflow. Give each measured lane its
own client with room for one idle HTTP/1 connection. A request takes a
free lane or goes straight to the shared client. A hundred callers can
still send a hundred requests at once. There is no queue or extra
deadline. The store's timeout applies on both paths.

Send uploads above 64 KiB, large byte ranges, multipart parts and
actor snapshots straight to the shared client. A download whose size
is unknown can take a lane. It gives the lane back when the body ends,
fails or is dropped. Other requests keep moving. Leave fast overflow
connections in the shared pool. There is no API to move one to a lane.

Keep the existing DNS, TLS, proxy and timeout settings. An explicit
idle limit reserves at least one place for overflow. Use fewer lanes
if necessary. Keep just the plain client if fewer than two lanes fit,
HTTP/2 is allowed or the preference is off.

## Cost

Keep 32 measured lanes on a node and eight in a command. A quiet node
opens no sockets until it sends a request and can reuse a single
socket. A lane opens one only if all measured sockets are busy.
Overflow handles bursts.

On Linux, one client retained about 78 KiB of heap before opening a
socket. About 58 KiB came from the verifier and system roots. The
median build took 1.27 ms. These are local costs with the installed
roots. We counted live allocation bytes across 128 clients in an
optimized build after warmup. We measured the verifier's share by
building clients without it in a separate run. No requests were sent.

Build the clients at setup, 32 in about 40 ms. Eight and the shared
client use about 700 KiB before sockets and buffers, 32 about 2.5 MiB. Cloning a client shares
its connection pool too. The stock connector cannot share just the
TLS configuration or roots between independent pools. With static
credentials the node's four stores share one transport. For all four
idle stores together we measured 708 KiB of heap with eight lanes, up
from 317 KiB with the preference off. Retry and delete rules stay with each store.
Keep clients separate when the credential provider may need different
HTTP settings.

## Choice and retirement

Take the free measured connection with the lowest recent median.
Use a free unmeasured connection or open a lane when needed.
No probes or speculative sends. With only one connection we have
no comparison.

Time each attempt from dispatch until its headers arrive. This is
the first byte we can observe here. Score only requests up to 64 KiB
with a response known to fit the same limit. A large transfer or
a response of unknown length cannot teach the pool. Forget the old
times on a changed socket, a lost answer, a close or a gap of 30 s.

Require five answers under 100 ms on a peer. That peer must have
answered since the candidate's penultimate answer. At least four of the
last five on the candidate, including the latest, must take at least
100 ms and at least three times that peer's median. This tolerates a
single outlier and avoids cycling connections when all are slow.
Retire at most one idle lane per transport in 30 s. Drop its client.
Build the replacement on a blocking worker. Only a request opens a
new socket. Overflow still works if the rebuild fails.

## Limits

A quiet client can keep one slow connection. Under sustained load
most requests can use overflow. The preference cannot avoid a slow
socket there. The [connection gauge](../monitoring.md#bucket-requests)
counts both lanes and overflow from their first response headers.
A silent close can count until idle expiry.

The loopback tests use a controlled clock for connection choice.
They use wall time for 200 simultaneous writes and a write beside
50 stalled streams. The load test runs 100 callers for three seconds
after warmup. Half the requests are reads. Four in ten are small
writes and one in ten sends 128 KiB. Connections answer in 40 ms.
In the second case one in three takes 300 ms. These tests say
nothing about the speed of a provider.

## Measured on a bucket

On 2026-12-28, three servers and an S3-compatible bucket in the same
region, with this client. On each server the preference was off and on
in turn, three times. Each caller wrote 400 bytes to its own key.

| Load on each server | | Mean | 90 % within | 99 % within |
| --- | --- | ---: | ---: | ---: |
| 4 callers, 200 ms apart | off | 75 ms | 227 ms | 441 ms |
| | on | 33 ms | 54 ms | 226 ms |
| 20 callers, 50 ms apart | off | 81 ms | 155 ms | 456 ms |
| | on | 77 ms | 136 ms | 333 ms |

The figures are means of nine runs, of 15 to 25 seconds each. With 4
callers all nine pairs were better with the preference on. With 20 the
means were better in five of nine: no clear difference. It was an hour in
which about a third of the connections were slow. Where all are alike
there is nothing to gain.
