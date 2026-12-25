"""What the connectors' modules (`pg`, `mysql`, `redis`, `nats`) share. It
imports none of the host's interfaces: a component imports a connector only when
the app imports that connector's module."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from . import Err

_KINDS = {
    "ConnectError_NotAllowed": "not-allowed",
    "ConnectError_Unavailable": "unavailable",
    "ConnectError_Timeout": "timeout",
    "ConnectError_UnknownOutcome": "unknown-outcome",
    "ConnectError_TooLarge": "too-large",
}


def connect_error(e):
    """The WIT `connect-error`: its kind and its text."""
    return _KINDS.get(type(e).__name__, "unknown-outcome"), getattr(e, "value", "")


def describe(kind: str, detail: str) -> str:
    """The text of a kind whose words do not depend on the connector."""
    words = {"not-allowed": "not allowed", "unknown-outcome": "unknown outcome"}.get(kind, kind)
    return f"{words}: {detail}" if detail else words


def host(lifted, call, f, *args):
    """`f(*args)`, the host's error as `lifted(error, call)` makes it."""
    try:
        return f(*args)
    except Err as e:
        raise lifted(e.value, call) from None


def missing(module: str, what: str) -> ImportError:
    return ImportError(
        f"wasmkeep: this component was built without {what}: import wasmkeep.{module} "
        "by its name in the app's own modules, where `python -m wasmkeep build` sees it"
    )


@dataclass(frozen=True)
class Rows:
    """The rows of a query: the columns, then one list of values per row, in
    column order."""

    columns: List[Any]
    rows: List[List[Any]]

    def __len__(self) -> int:
        return len(self.rows)

    def __iter__(self):
        return iter(self.rows)

    def column(self, name: str) -> Optional[int]:
        """The index of the first column of this name, or None."""
        for i, c in enumerate(self.columns):
            if c.name == name:
                return i
        return None

    def get(self, row: int, name: str) -> Any:
        """The value at `row` in the first column named `name`; None too when
        there is no such row or column."""
        i = self.column(name)
        return None if i is None or not 0 <= row < len(self.rows) else self.rows[row][i]

    def objects(self) -> List[Dict[str, Any]]:
        """The rows as dicts by column name (a repeated name keeps its first
        value, as `get` does)."""
        out = []
        for row in self.rows:
            o: Dict[str, Any] = {}
            for c, v in zip(self.columns, row):
                o.setdefault(c.name, v)
            out.append(o)
        return out
