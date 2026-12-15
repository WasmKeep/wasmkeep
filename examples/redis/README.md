# Visits in Redis or Valkey

An actor per page (`visits/<page>`) that counts its visits in a Redis or
Valkey server, through the app's connection binding `cache`
([guide](../../docs/connect-redis.md),
[ADR 0032](../../docs/adr/0032-external-databases-and-brokers.md)). The
node holds the server's URL and password; the actor only names the
binding, with [`wasmkeep_sdk::redis`](../../crates/wasmkeep-sdk/src/redis.rs).

The routes are listed at the top of [`src/lib.rs`](src/lib.rs). The point
of the example is the write: `POST /visits` takes the visit's key from the
client's `Idempotency-Key` header, and a script marks the key and raises
the count only when the mark is new, in one step on the server. A client
that resends after a lost answer, an event run again on another node, or
the actor's own retry after `timeout` or `unknown-outcome` all count the
visit once. The same app in TypeScript is
[`examples/ts-redis`](../ts-redis), with the same routes and answers.

## Run it

You need a Redis or Valkey on this machine (`wasmkeep dev` opens the
loopback to connections; any other private address needs
`--allow-connection` on a node). The example counts with a script, and
scripts run only for a Redis user that cannot run `MIGRATE` or `CLUSTER
MEET` ([why](../../docs/connect-redis.md#scripts-need-a-narrowed-redis-user)),
so give it one. From this directory:

```bash
redis-cli ACL SETUSER visits on '>visits-pw' '~*' '&*' '+@all' -migrate '-cluster|meet'
# The URL is read by the node only: keep this file out of version control.
echo 'cache=redis://visits:visits-pw@127.0.0.1:6379/0' > .connections.local
chmod 600 .connections.local
cargo run --manifest-path ../../Cargo.toml -p wasmkeep-cli -- dev
```

In another terminal:

```bash
curl -X POST -H 'Idempotency-Key: 7f3a' localhost:8080/actor/visits/home/visits   # 201 counted 1
curl -X POST -H 'Idempotency-Key: 7f3a' localhost:8080/actor/visits/home/visits   # 200 already counted 1
curl -X POST -H 'Idempotency-Key: 9b21' localhost:8080/actor/visits/home/visits   # 201 counted 2
curl localhost:8080/actor/visits/home/visits                                       # total 2, then 9b21, 7f3a
```

A `503` with `Retry-After` means the call was not made (`unavailable`) or
its outcome is unknown: resend the same request, with the same key.

The class is `access = "open"` to keep the example short: anyone can
count a visit for any page. A real app puts a front, or an access rule,
in front of it.
