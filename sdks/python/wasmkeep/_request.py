"""What a request says of who sent it: `caller`, `host` and `scheme`. Pure:
nothing here imports the host."""

import re
from dataclasses import dataclass
from typing import Optional
from urllib.parse import quote, unquote_to_bytes

from .headers import Headers


class ActorAddress:
    """An actor's address. Within a tenant, `f"{class_name}/{name}"` is what
    `actors.call` takes."""

    def __init__(self, tenant: str, class_name: str, name: str):
        self.tenant = tenant
        self.class_name = class_name
        self.name = name

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ActorAddress) and vars(self) == vars(other)

    def __hash__(self) -> int:
        return hash((self.tenant, self.class_name, self.name))

    def __repr__(self) -> str:
        return f"ActorAddress({self.tenant!r}, {self.class_name!r}, {self.name!r})"


def encode_name(name: str) -> str:
    """Percent-encodes every byte but ASCII letters, digits and `-._~`, as the
    node encodes names in `x-wasmkeep-caller`."""
    return quote(name, safe="")


@dataclass(frozen=True)
class Caller:
    """Who sent a request. `kind`: "front", the app's front; "actor", another
    actor of the app (then `address` is its own); "outside", a client."""

    kind: str
    address: Optional[ActorAddress] = None


OUTSIDE = Caller("outside")


def parse_caller(value: Optional[str]) -> Caller:
    """Reads an `x-wasmkeep-caller` value (None: the header is absent). What the
    node never sends is "outside", so that nothing passes for the front or for
    an actor."""
    parts = (value or "").split("/", 2)
    if len(parts) < 3 or not all(parts):
        return OUTSIDE
    tenant, class_name, name = parts
    if class_name == "_front":
        return Caller("front") if name == "main" else OUTSIDE
    if class_name != "_jobs" and not re.match("[a-z]", class_name):
        return OUTSIDE
    if re.search("%(?![0-9a-fA-F]{2})", name):
        return OUTSIDE
    try:
        decoded = unquote_to_bytes(name).decode()
    except UnicodeDecodeError:
        return OUTSIDE
    return OUTSIDE if "\0" in decoded else Caller("actor", ActorAddress(tenant, class_name, decoded))


def caller(req) -> Caller:
    """Who sent `req`, as the node says in `x-wasmkeep-caller`:

    ```python
    if caller(req).kind != "front":
        return Response("forbidden\\n", 403)
    ```

    Only the node sets that header: it takes away any that a client sends, and
    any that an actor sets on `actors.call`. A class that is `internal` is not
    reached from outside at all."""
    return parse_caller(req.fields.get("x-wasmkeep-caller"))


def host(req) -> Optional[str]:
    """The request's authority: the client's `Host`. Behind a proxy, the client's
    only if the proxy passes it. The client chooses it and the node does not
    check it: escape it where it goes, and hold it against the names you serve
    before you trust it."""
    return req.authority


def scheme_of(fields: Headers) -> str:
    first = (fields.get("x-forwarded-proto") or "").split(",")[0].strip(" \t")
    return "https" if first.lower() == "https" and first.isascii() else "http"


def scheme(req) -> str:
    """"https" when the first `X-Forwarded-Proto` value is `https`, else "http". A
    client can send that header too: the answer is as good as the proxy in front
    of the node, which must replace it. Use it to build links and redirects,
    never to decide what a request may do."""
    return scheme_of(req.fields)
