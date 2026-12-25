"""PostgreSQL transactions across calls (ADR 0032, section 6): `begin` lends one
pooled connection of a binding to this event, the statements run on it with
code between them, and `commit` or `rollback` ends it.

```python
from wasmkeep import pg_transactions

with pg_transactions.begin("main") as tx:
    [row] = tx.query("SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", [id]).objects()
    if int(row["balance"]) < amount:
        raise ValueError("insufficient funds")  # rolled back
    tx.exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", [amount, id])
    tx.commit()  # without it, the block's end rolls back
```

What holds:

- one open transaction per event, across bindings; and while it is open,
  `pg.query`, `pg.exec` and `pg.batch` on its binding are refused
  (`not-allowed`): run the statement in the transaction;
- it lives at most the binding's `transaction-timeout-ms` from `begin` (5 s by
  default, at most 10 s), never past the event: the node then rolls it back,
  and every later call answers `timeout`;
- closed, or left open when the event ends or fails, it is rolled back;
- `commit` answers `unknown-outcome` when its answer is lost: the transaction
  may have been kept, so a retried transaction must be keyed;
- refused on a `read-only` binding, before anything is sent.

A module of its own: a component that imports it is deployed only once every
node of the app carries transactions across calls.
"""

from typing import Optional, Sequence

from .pg import Param, PgError, Rows, _host, _rows, _to_wire

# As in wasmkeep/__init__.py: these exist only inside a component.
try:
    from wit_world.imports import postgres as _pg
    from wit_world.imports import postgres_transactions as _tx
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _pg = _tx = _Outside()
except ImportError as _narrow:
    raise ImportError(
        "wasmkeep: this component was built without transactions: import wasmkeep.pg_transactions "
        "by its name in the app's own modules, where `python -m wasmkeep build` sees it"
    ) from _narrow

__all__ = ["Transaction", "begin"]


class Transaction:
    """An open transaction, on a connection lent to this event alone. Every
    method raises a `PgError`. After `commit`, `rollback`, its timeout or the
    end of its event, every call on it raises (`timeout` after its timeout,
    `not-allowed` otherwise)."""

    def __init__(self, tx):
        self._open = tx

    def _tx(self):
        if self._open is None:
            raise PgError("not-allowed", "the transaction is closed")
        return self._open

    def query(self, sql: str, params: Sequence[Param] = (), *, timeout_ms: Optional[int] = None) -> Rows:
        """One statement that returns rows. A `sql` error aborts the
        transaction on the server: its later statements are refused there, and
        `commit` keeps nothing."""
        values = [_to_wire(p) for p in params]
        return _rows(_host("transaction", self._tx().query, sql, values, _pg.Options(timeout_ms)))

    def exec(self, sql: str, params: Sequence[Param] = (), *, timeout_ms: Optional[int] = None) -> int:
        """One statement that returns no rows; returns the number of rows it
        changed."""
        values = [_to_wire(p) for p in params]
        return _host("transaction", self._tx().exec, sql, values, _pg.Options(timeout_ms))

    def commit(self) -> None:
        """Commits, and gives the connection back. A `sql` error (a deferred
        constraint, or a transaction an earlier error aborted) means nothing
        was kept; `unknown-outcome`, that it may have been."""
        try:
            _host("transaction", self._tx().commit)
        finally:
            self.close()

    def rollback(self) -> None:
        """Rolls back, and gives the connection back."""
        try:
            _host("transaction", self._tx().rollback)
        finally:
            self.close()

    def close(self) -> None:
        """Lets go of the transaction: rolled back if still open. Safe to call
        more than once, and after `commit` or `rollback`."""
        tx, self._open = self._open, None
        if tx is not None:
            tx.__exit__(None, None, None)

    def __enter__(self) -> "Transaction":
        return self

    def __exit__(self, *failure) -> None:
        self.close()


def begin(binding: str, *, timeout_ms: Optional[int] = None) -> Transaction:
    """Begins a transaction on a connection of `binding`; `timeout_ms` bounds
    the wait for a connection and the `BEGIN` (5,000 by default). Raises a
    `PgError`."""
    return Transaction(_host("transaction", _tx.begin, binding, _pg.Options(timeout_ms)))
