# Orders in MySQL or MariaDB

An actor per customer (`orders/<customer>`) that keeps its orders in a
MySQL or MariaDB, through the app's connection binding `main`
([guide](../../docs/connect-mysql.md),
[ADR 0032](../../docs/adr/0032-external-databases-and-brokers.md)). The
node holds the server's URL and password; the actor only names the
binding, with [`wasmkeep_sdk::mysql`](../../crates/wasmkeep-sdk/src/mysql.rs).

The routes are listed at the top of [`src/lib.rs`](src/lib.rs). The point
of the example is the write: `POST /orders` takes the order's key from the
client's `Idempotency-Key` header, and `INSERT IGNORE` on the key's unique
index places the order once. A client that resends after a lost answer,
an event run again on another node, or the actor's own retry after
`timeout` or `unknown-outcome` all place it once; the order's id comes
back from `exec` the first time. On a duplicate the actor checks the exact
key, customer and item before returning the saved id. A mismatch gets
`409`, including when the index matched two keys that differ in case.

## Run it

You need a MySQL or MariaDB on this machine (`wasmkeep dev` opens the
loopback to connections; any other private address needs
`--allow-connection` on a node), with the table:

```sql
CREATE TABLE orders (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    customer VARCHAR(128) NOT NULL,
    item VARCHAR(256) NOT NULL,
    placed DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY (customer, id)
) ENGINE = InnoDB;
```

From this directory:

```bash
# The URL is read by the node only: keep this file out of version control.
echo 'main=mysql://shop:secret@127.0.0.1:3306/shop?ssl-mode=DISABLED' > .connections.local
chmod 600 .connections.local
cargo run --manifest-path ../../Cargo.toml -p wasmkeep-cli -- dev
```

Over plain TCP a MySQL 8 user (`caching_sha2_password`) logs in only once
the server's cache holds it: log in once over TLS after the server starts
(`mysql --ssl-mode=REQUIRED -u shop -p`), or use TLS
([the guide](../../docs/connect-mysql.md#where-a-connection-may-go) says
why).

In another terminal:

```bash
curl -X POST -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/ada/orders   # 201 placed 1
curl -X POST -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/ada/orders   # 200 already placed 1
curl -X POST -H 'Idempotency-Key: 7f3a' -d 'cake' localhost:8080/actor/orders/ada/orders  # 409
curl -X POST -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/bob/orders   # 409
curl -X POST -H 'Idempotency-Key: 9b21' -d 'cake' localhost:8080/actor/orders/ada/orders  # 201 placed <id>
curl localhost:8080/actor/orders/ada/orders                                               # cake, then tea
```

A `503` with `Retry-After` means the call was not made (`unavailable`) or
its outcome is unknown: resend the same request, with the same key.

The class is `access = "open"` to keep the example short: anyone can
place an order for any customer. A real app puts a front, or an access
rule, in front of it.
