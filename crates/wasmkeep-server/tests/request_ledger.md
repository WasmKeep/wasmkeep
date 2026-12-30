# The request ledger

What each single operation of an actor asks of the bucket, checked by
`request_ledger.rs` at every pull request: a change that moves a number
fails there, and prints the line to put here if it is meant.

- **In sequence**: how many of the requests before the answer are waited
  for one after the other. With a bucket 50 ms away, that many times 50 ms
  is the least the caller waits. Requests sent together count once.
- **Before the answer**: the operation's own requests, by operation and by
  key family (the `family` label of `wasmkeep_bucket_requests_total`). A
  read of an absent object counts like any other.
- **After the answer**: what the operation still causes once its caller
  has its answer. An actor going to sleep answers nobody, nor
  do an operator's delete and restore: all they ask for is in the first two columns.

Two nodes, a and b, and every actor on a. What nodes send at rest
(heartbeats, their leases, listings) is not here: `bench/idle-requests.py`
counts it. `other` is the app's generation floor, and one listing of the
app's folders when it has none yet. "The first actor of an app" is also the
first its node acquires: the app's floor is written once,
`formats/.../recorded-head` is read once per node, and a node looks once whether the
app is encrypted (two GETs, the app's upgrade record among them, and one LIST where
there is no key) before it acquires anything, so none of them is in the lines below it.
Before that look it lists all nodes, once in each lease epoch: that is among the
heartbeats, which are not here.

Whether the app goes by its ownership records (ADR 0068) is known before a hold restores: the
app's upgrade floor and one LIST of `nodes/`, sent together, then a GET of each node at once.
An acquisition sends them beside the read and the write of the actor's record, so no line
waits for them. The answer is used by every actor of the node for 10 s, or for one heartbeat
horizon if that is shorter: here it is 1.6 s, since the nodes beat every half second. So each
line below that acquires an actor has these requests (1 GET formats, 1 LIST nodes and 2 GET nodes)
unless the operation before it asked a moment ago.

A released actor's wake reads its ownership record twice: routing asks who holds
it, and the acquisition asks again before it writes. Writing over the record that
routing read was considered, built and left out on 2026-12-24. It saves that one
read, but it is a second way to own an actor: its own path through the
acquisition, and a rule that every later one would have to keep (no read used
across a hold by the same process, or a stale read back passes for one's own
write).

A takeover whose actor somebody asked for while the dead node's lease ran out
lists the history twice, before and after. Each object is still read once: the
last segment by the restore, the others early. A test of its own holds that, since
how often the actor's record is read meanwhile depends on the time.

| Operation | In sequence | Before the answer | After the answer |
| --- | --- | --- | --- |
| create, the first actor of an app | 16 | 4 GET apps, 4 GET formats, 2 GET nodes, 1 GET other, 2 GET owners, 1 LIST formats, 2 LIST history, 1 LIST nodes, 1 LIST other, 1 PUT other, 1 PUT owners, 1 PUT snapshot | 1 PUT wal |
| create | 7 | 1 GET formats, 2 GET nodes, 1 GET other, 2 GET owners, 2 LIST history, 1 LIST nodes, 1 PUT owners, 1 PUT snapshot | 1 PUT wal |
| read, resident | 0 | - | - |
| read, forwarded, 2 s after the last | 1 | 1 GET owners | - |
| read, forwarded, under 1 s after the last | 0 | - | - |
| read, forwarded, one every 0.7 s | 0 | - | - |
| write, strict, plain | 0 | - | 1 PUT wal |
| write, strict, durable | 1 | 1 PUT wal | - |
| write, batched, plain | 0 | - | 1 PUT wal |
| read, forwarded, the first, bucket 400 ms away | 1 | 1 GET owners | - |
| event that sets its alarm again | 0 | - | 1 DELETE alarms, 1 PUT alarms, 1 PUT wal |
| read, right after such an event | 2 | 1 PUT alarms, 1 PUT wal | 1 DELETE alarms |
| write, strict, durable, alarm set again | 2 | 1 PUT alarms, 1 PUT wal | 1 DELETE alarms |
| flush, strict, alarm set again | 2 | 1 PUT alarms, 1 PUT wal | 1 DELETE alarms |
| sweep, an alarm entry with nothing left | 3 | 2 GET owners, 1 LIST history | - |
| sleep, after a write | 3 | 1 LIST history, 1 PUT owners, 1 PUT snapshot | - |
| wake, released, same node | 4 | 1 GET formats, 2 GET nodes, 2 GET owners, 1 LIST history, 1 LIST nodes, 1 PUT owners | - |
| sleep, nothing written | 1 | 1 PUT owners | - |
| wake, released, other node | 5 | 1 GET formats, 2 GET nodes, 2 GET owners, 1 GET snapshot, 1 LIST history, 1 LIST nodes, 1 PUT owners | - |
| sleep, a socket open (parked) | 2 | 1 LIST history, 1 PUT snapshot | - |
| wake, parked | 3 | 1 GET formats, 2 GET nodes, 1 GET owners, 1 LIST history, 1 LIST nodes, 1 PUT owners | - |
| delete, asked by an operator, resident | 9 | 1 DELETE deletes, 1 DELETE snapshot, 1 DELETE wal, 1 LIST blobs, 1 LIST deletes, 1 LIST history, 2 PUT blobs, 1 PUT control, 1 PUT deletes, 1 PUT ended, 1 PUT owners, 1 PUT snapshot, 1 PUT wal | - |
| restore, asked by an operator, resident | 12 | 2 DELETE restores, 3 GET restores, 8 HEAD apps, 1 LIST ended, 1 LIST history, 2 LIST restores, 1 PUT control, 1 PUT owners, 2 PUT restores, 1 PUT snapshot, 1 PUT wal | - |
| takeover, its node fenced | 6 | 1 GET formats, 3 GET nodes, 2 GET owners, 1 GET snapshot, 1 GET wal, 1 LIST history, 1 LIST nodes, 1 PUT owners | - |
