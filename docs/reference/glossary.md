# Glossary

The words that the docs use, in alphabetical order. Each links to the page that
explains it.

| Word | Meaning |
| --- | --- |
| **actor** | One named instance of a class, with its own SQLite database. It handles one event at a time, on one node. [Concepts](../build/concepts.md#addresses) |
| **alarm** | A time at which an actor wakes up by itself. [Alarms](../build/concepts.md#alarms) |
| **app** | Your classes, with an optional front and static files, deployed together. Its name is `TENANT/APP`. [The project file](project-file.md) |
| **batched writes** | A write mode: plain writes reach the bucket a little later. Faster, but a crash can lose the last ones. [Batched writes](../build/what-saved-means.md#batched-writes) |
| **change feed** | A copy of changed actor data, to Parquet files or PostgreSQL. [The change feed](../operate/change-feed.md) |
| **channel** | One of several actors that a client reaches over the same WebSocket. [Channels](../build/concepts.md#channels-several-actors-over-one-socket) |
| **class** | One kind of actor: a compiled component with a name. [Concepts](../build/concepts.md#addresses) |
| **connection** | A named outside service, such as a PostgreSQL, with its URL kept by the node. [Connections](../connect/connections.md) |
| **drain** | To make a node give its actors to the others, before you stop it. [Drain a node](../operate/cluster-operations.md#draining-a-node) |
| **edge** | In a big room, an actor that holds some of the clients' WebSockets. [Live rooms](../build/live-rooms.md) |
| **event** | One request, message or alarm that an actor handles. [Events](../build/concepts.md#events) |
| **front** | The part of an app without its own data. It answers the paths outside `/actor/` that no static file has, and calls actors. [The front](../build/concepts.md#the-front) |
| **gated writes** | A write mode, in preview: your code goes on at once, and the node holds the answer until the bucket has the write. [Gated writes](../build/what-saved-means.md#gated-writes) |
| **generation** | A number that grows each time a node takes an actor. It stops an old owner from writing over a new one. [How a cluster works](../operate/cluster.md#how-it-works) |
| **head** | The last state of an actor that the bucket confirmed. [Recorded heads](../operate/upgrading.md#the-recorded-head-ownership-format) |
| **hibernate** | An idle actor leaves memory. The next event wakes it. [Life cycle](../build/concepts.md#life-cycle) |
| **history** | What the bucket keeps of an actor: its segments and snapshots. Any node can restore the actor from it. [History](../operate/cluster.md#history-in-the-bucket) |
| **hold** | The time during which one node owns an actor. Also: a restored sharded map that waits for your check. [How a cluster works](../operate/cluster.md#how-it-works), [restore a map](../operate/backup-and-restore.md#a-sharded-key-value-store-hold-then-check) |
| **lease** | A node's right to run actors. The node renews it in the bucket. [How a cluster works](../operate/cluster.md#how-it-works) |
| **node** | One `wasmkeep serve` process in a cluster. [How a cluster works](../operate/cluster.md) |
| **peer-held writes** | A write mode: a write is confirmed when another node has it on disk, before the bucket does. [Peer-held writes](../build/what-saved-means.md#peer-held-writes) |
| **placement** | The choice of the node that wakes an actor. [Placement](../operate/failover-and-scaling.md#placement-at-wake-up) |
| **pusher** | In a big room, the actor that sends new messages to the edges. [Live rooms](../build/live-rooms.md) |
| **relay** | A node that passes a WebSocket on to the node that has the actor. In a big room, also a class between the room and its edges. [WebSockets in a cluster](../operate/cluster.md#websockets) |
| **room** | An actor that keeps messages and sends them to many clients. [Live rooms](../build/live-rooms.md) |
| **segment** | One object of an actor's history: the writes of one event, or of several with batched writes. [Replication](../operate/cluster.md#replication) |
| **sharded map** | A key-value store split over many actors, in preview. [Sharded maps](../build/sharded-maps.md) |
| **snapshot** | A whole copy of an actor's database in the bucket. [History](../operate/cluster.md#history-in-the-bucket) |
| **spread** | To put the actors of a class on different nodes, by name. [Moving running actors](../operate/failover-and-scaling.md#moving-running-actors) |
| **tenant** | The owner of apps: a team, or a client of the person who runs the servers. Not a customer of your app. [Concepts](../build/concepts.md#addresses) |
| **tombstone** | A record in the bucket that says an app is deleted. Nodes then stop serving it. [Delete an app](../operate/cluster-operations.md#deleting-an-app) |
| **upgrade floor** | The oldest version of WasmKeep that may still join the cluster. [Upgrading](../operate/upgrading.md#versions-the-upgrade-floor-and-finalize) |
| **witness** | The other node that holds a peer-held write until the bucket has it. [Peer-held writes](../build/what-saved-means.md#peer-held-writes) |
