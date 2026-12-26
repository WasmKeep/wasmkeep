"""Tests of an app whose node dies, at the moment of a write that no request from outside
can choose. For this machine, with unittest, pytest or another; not for a component.

```python
from wasmkeep.test_kit import NoAnswer, TestApp, every_death

def test_an_order_sent_again_is_kept_once():
    with TestApp("wasmkeep.toml") as app:
        order = lambda: app.post("/orders", b"tea", {"idempotency-key": "k1"})
        app.node_dies(after="save", actor="orders/main")  # at its next durable write, once
        with pytest.raises(NoAnswer):                     # it may have happened
            order()
        assert order().status == 200                      # on a new node, with an empty disk
        assert app.get("/orders").text() == "tea\\n"

def test_an_order_is_kept_once_wherever_the_node_dies():
    def test(app):
        order = app.send_until_answered("POST", "/orders", b"tea", {"idempotency-key": "k1"})
        assert order.status == 200
        assert app.send_until_answered("GET", "/orders").text() == "tea\\n"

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
        try:
            ready = self._line().get("ready", {})
            if ready.get("form") != _FORM:
                raise RuntimeError(
                    "this SDK and the wasmkeep command do not fit each other: use the same version"
                )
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
        try:
            self._kit.stdin.close()
        except OSError:
            pass
        self._kit.wait()
        self._kit.stdout.close()

    def __enter__(self) -> "TestApp":
        return self

    def __exit__(self, kind, error, trace) -> None:
        try:
            status = self._ask(do="status")
        except Exception:
            status = {}
        self._end()
        if kind is not None:
            if status.get("stalls"):
                print(
                    f"note: this machine stood still, or was too busy, {status['stalls']} times during this test, "
                    "for longer than a node's lease. The failure may come from that alone: run it again",
                    file=sys.stderr,
                )
        elif status.get("armed"):
            raise AssertionError(
                f"the node was to die at a write of {status['armed']['actor']}, and that actor saved nothing since"
            )

    def close(self) -> None:
        """Ends the app, without a look at a death that did not come: `with` has one."""
        self._end()

    def node_dies(self, *, before: Optional[str] = None, after: Optional[str] = None, actor: str) -> None:
        """Kills the node at the next durable write of `actor` (`orders/main`), once: with
        `before="save"` nothing of it is left, and with `after="save"` it is kept, and nobody
        hears of it. The next node starts by itself, with an empty disk. A death that has not
        come when `with` ends the app fails the test: it would have tested nothing."""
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
        """Any request, once: raises `NoAnswer` when the node dies. What was asked for may have
        happened."""
        connection = http.client.HTTPConnection(self.url[len("http://") :], timeout=60)
        try:
            connection.request(
                method, path, body.encode() if isinstance(body, str) else body, {"Connection": "close", **(headers or {})}
            )
            answer = connection.getresponse()
            return Response(answer.status, answer.headers, answer.read())
        except (OSError, http.client.HTTPException) as e:
            raise NoAnswer(f"no answer ({e!r}): it may have happened") from e
        finally:
            connection.close()

    def send_until_answered(
        self, method: str, path: str, body: Union[bytes, str] = b"", headers: Optional[Mapping[str, str]] = None
    ) -> Response:
        """The same until an answer comes, a minute at most: as a client does that may send it
        again."""
        end = time.monotonic() + 60
        while True:
            try:
                return self.send(method, path, body, headers)
            except NoAnswer:
                if time.monotonic() > end:
                    raise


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
            try:
                test(app)
            except Exception as wrong:
                said = app._ask(do="case", failed=True)
                if "failed" in said:
                    print(f"every_death: {said['failed']}", file=sys.stderr)
                    raise wrong
            else:
                said = app._ask(do="case")
        if "says" in said:
            raise AssertionError(f"every_death: {said['says']}")
        if not said.get("deaths"):
            raise AssertionError("every_death: the app saved nothing in this test, so no node died")
    finally:
        app.close()
