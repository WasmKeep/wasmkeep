"""Tests of an app whose node dies, at the moment of a write that no request from outside
can choose. For this machine, with unittest, pytest or another; not for a component.

```python
from wasmkeep.test_kit import NoAnswer, TestApp, every_death

def test_an_order_sent_again_is_kept_once():
    with TestApp("wasmkeep.toml") as app:
        order = lambda: app.post("/actor/orders/main", b"tea", {"idempotency-key": "k1"})
        app.node_dies(after="save", actor="orders/main")  # at its next durable write, once
        with pytest.raises(NoAnswer):                     # it may have happened
            order()
        assert order().status == 200                      # on a new node, with an empty disk
        assert app.get("/actor/orders/main").text() == "tea\\n"

def test_an_order_is_kept_once_wherever_the_node_dies():
    def test(app):
        order = app.send_until_answered("POST", "/actor/orders/main", b"tea", {"idempotency-key": "k1"})
        assert order.status == 200
        assert app.send_until_answered("GET", "/actor/orders/main").text() == "tea\\n"

    every_death("wasmkeep.toml", test)
```

It builds the project and runs it on a real node, with a bucket in memory, and needs the
`wasmkeep` command of this version: on `PATH`, or named by `WASMKEEP_BIN`. The app's
language does not matter. What it does not promise: docs/build/testing.md.
"""

import http.client
import json
import os
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Dict, Mapping, Optional, Sequence, Union

__all__ = ["NoAnswer", "Response", "TestApp", "every_death"]

# The form of the lines that `wasmkeep test-kit` speaks.
_FORM = 1
_MISFIT = "this SDK and the wasmkeep command do not fit each other: use the same version"
# How long a request may take, whatever comes of it, and how long the same is sent again.
_MINUTE = 60


class NoAnswer(Exception):
    """No whole answer came: nobody knows whether what was asked for happened."""


class Response:
    """The app's answer."""

    def __init__(self, status: int, headers: http.client.HTTPMessage, body: bytes):
        self.status = status
        self.body = body
        self._headers = headers

    def header(self, name: str) -> Optional[str]:
        """The first value of this header, its name in any case."""
        return self._headers.get(name)

    def text(self) -> str:
        """The body as text; what is not UTF-8 as U+FFFD."""
        return self.body.decode("utf-8", "replace")

    def __repr__(self) -> str:
        return f"<Response {self.status} {self.text()!r}>"


class TestApp:
    """An app of a `wasmkeep.toml` (or its directory) on a node of its own; `with` ends it.

    `values` are read by the front and every class with `env.get`: over `.env.local`, which
    reaches them as with `wasmkeep dev`. What the project `requires` needs one. `serve` has
    flags of `wasmkeep serve`, such as `["--allow-outbound", "127.0.0.1"]` for a server of the
    test's own."""

    # Its name is not that of a test.
    __test__ = False

    def __init__(
        self,
        project: Union[str, "os.PathLike[str]"],
        *,
        values: Optional[Mapping[str, str]] = None,
        serve: Sequence[str] = (),
    ):
        program = os.environ.get("WASMKEEP_BIN") or "wasmkeep"
        given = [f"--value={name}={value}" for name, value in (values or {}).items()]
        try:
            self._kit = subprocess.Popen(
                [program, "test-kit", "--project", os.fspath(project), *given, "--", *serve],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
            )
        except OSError as e:
            raise RuntimeError(
                f"the test kit needs the wasmkeep command, on PATH or named by WASMKEEP_BIN (here {program}): {e}"
            ) from e
        self._asking = threading.Lock()
        self._closed = False
        try:
            ready = self._line().get("ready", {})
            if ready.get("form") != _FORM:
                raise RuntimeError(_MISFIT)
        except BaseException:
            self._end()
            raise
        self.url: str = ready["url"]
        """Where the app answers, the same through every death. A request that comes while a
        node is dead waits for the next one."""

    def _line(self) -> Dict[str, Any]:
        line = self._kit.stdout.readline()
        if not line:
            raise RuntimeError("the test kit ended: its log is above")
        return json.loads(line)

    def _ask(self, **asked: Any) -> Dict[str, Any]:
        with self._asking:
            try:
                self._kit.stdin.write(json.dumps(asked).encode() + b"\n")
                self._kit.stdin.flush()
            except OSError:
                pass  # One that ended says so in its next line.
            said = self._line()
        if "error" in said:
            raise ValueError(said["error"])
        return said["ok"]

    def _end(self) -> None:
        # The end of its input ends the kit, and its node.
        self._closed = True
        try:
            self._kit.stdin.close()
        except OSError:
            pass
        self._kit.wait()
        self._kit.stdout.close()

    def __enter__(self) -> "TestApp":
        return self

    def __exit__(self, kind, error, trace) -> None:
        if kind is None:
            self.close()
        else:
            self._end()

    def close(self) -> None:
        """Ends the app, as `with` does. Raises `AssertionError` if a death that was asked for
        has not come: the test would have tested nothing."""
        if self._closed:
            return
        try:
            armed = self._ask(do="status").get("armed")
        finally:
            self._end()
        if armed:
            raise AssertionError(
                f"the node was to die at a write of {armed['actor']}, and that actor saved nothing since"
            )

    def node_dies(self, *, before: Optional[str] = None, after: Optional[str] = None, actor: str) -> None:
        """Kills the node at the next durable write of `actor` (`orders/main`), once: with
        `before="save"` nothing of it is left, and with `after="save"` it is kept, and nobody
        hears of it. The next node starts by itself, with an empty disk. A death that has not
        come when the app ends, by `with` or `close`, fails the test: it would have tested nothing."""
        if (before == "save") == (after == "save"):
            raise TypeError('node_dies takes before="save" or after="save"')
        self._ask(do="die", at="before-save" if before else "after-save", actor=actor)

    def node_dies_now(self) -> None:
        """Kills the node now, and returns when the next one is there."""
        self._ask(do="die", at="now")

    def deaths(self) -> int:
        """How many nodes have died."""
        return len(self._ask(do="status")["deaths"])

    def get(self, path: str, headers: Optional[Mapping[str, str]] = None) -> Response:
        """A GET, once: raises `NoAnswer` when the node dies."""
        return self.send("GET", path, b"", headers)

    def post(self, path: str, body: Union[bytes, str] = b"", headers: Optional[Mapping[str, str]] = None) -> Response:
        """A POST, once: raises `NoAnswer` when the node dies."""
        return self.send("POST", path, body, headers)

    def send(
        self, method: str, path: str, body: Union[bytes, str] = b"", headers: Optional[Mapping[str, str]] = None
    ) -> Response:
        """Any request, once: raises `NoAnswer` when the node dies, and after a minute. What was
        asked for may have happened."""
        end = time.monotonic() + _MINUTE
        connection = http.client.HTTPConnection(self.url[len("http://") :], timeout=_MINUTE)
        try:
            connection.request(
                method, path, body.encode() if isinstance(body, str) else body, {"Connection": "close", **(headers or {})}
            )
            # Kept: the connection lets go of it once the answer begins.
            wire = connection.sock
            answer = connection.getresponse()
            whole = bytearray()
            while True:
                left = end - time.monotonic()
                if left <= 0:
                    raise TimeoutError("a minute went by")
                if not answer.isclosed():
                    wire.settimeout(left)
                some = answer.read1(65536)
                if not some:
                    break
                whole += some
            if answer.length:
                raise http.client.IncompleteRead(bytes(whole), answer.length)
            return Response(answer.status, answer.headers, bytes(whole))
        except (OSError, http.client.HTTPException) as e:
            raise NoAnswer(f"no answer ({e!r}): it may have happened") from e
        finally:
            connection.close()

    def send_until_answered(
        self, method: str, path: str, body: Union[bytes, str] = b"", headers: Optional[Mapping[str, str]] = None
    ) -> Response:
        """The same until an answer comes, a minute at most: as a client does that may send it
        again."""
        end = time.monotonic() + _MINUTE
        while True:
            try:
                return self.send(method, path, body, headers)
            except NoAnswer:
                if time.monotonic() > end:
                    raise
            time.sleep(0.01)


def every_death(
    project: Union[str, "os.PathLike[str]"],
    test: Callable[[TestApp], None],
    *,
    values: Optional[Mapping[str, str]] = None,
    serve: Sequence[str] = (),
) -> None:
    """Runs `test` twice without a death, and then once for each death that can come: before
    each write that the app saved in the first run, and after it. Each run has the app as it
    was deployed. Allow some 3 s for each.

    Write the test as its clients behave: one that has no answer sends the same again. And
    have it save the same each time: no random number of requests, no alarm that may come or
    not.

    It raises what `test` does, after a line that says where the node died; and
    `AssertionError` if the app does not save the same in each run, or nothing. If the machine
    stood still, or was too busy, meanwhile, the run is made again; the third time it says so,
    and nothing of the app."""
    app = TestApp(project, values=values, serve=serve)
    try:
        said = app._ask(do="case")
        while said.get("case"):
            wrong = None
            try:
                test(app)
            except Exception as e:
                wrong = e
            said = app._ask(do="case", failed=wrong is not None)
            if "says" in said:
                raise AssertionError(said["says"])
            if wrong and "failed" in said:
                print(f"test kit: {said['failed']}", file=sys.stderr)
                raise wrong
            # It is made again, or the kit has no word for it.
            if wrong and not said.get("case"):
                raise RuntimeError(_MISFIT)
        if "deaths" not in said:
            raise RuntimeError(_MISFIT)
        if not said["deaths"]:
            raise AssertionError("the app saved nothing in this test, so no node died")
    finally:
        app._end()
