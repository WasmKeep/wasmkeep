"""HTTP failures must not expose details or leave WASI resources to GC."""

import io
import unittest
from contextlib import redirect_stderr
from unittest.mock import Mock, patch

import host_stub  # noqa: F401 - before wasmkeep
from host_stub import Err, Ok

import wasmkeep


class Resource:
    def __init__(self, name, events):
        self.name = name
        self.events = events

    def __exit__(self, *_):
        self.events.append(self.name)


class Http(unittest.TestCase):
    def incoming(self, reads=(), trailers=None):
        """A request whose body reads `reads`, then finishes with a
        future whose `get` answers each of `trailers` in turn."""
        events = []
        stream = Resource("stream", events)
        stream.blocking_read = Mock(side_effect=reads)
        body = Resource("body", events)
        body.stream = Mock(return_value=stream)
        request = Resource("request", events)
        request.consume = Mock(return_value=body)
        future = Resource("trailers", events)
        answers = iter(trailers if trailers is not None else [Ok(Ok(None))])
        # Returned, not raised: `Err` is an exception here.
        future.get = Mock(side_effect=lambda: next(answers))
        ready = Resource("pollable", events)
        ready.block = Mock(side_effect=lambda: events.append("block"))
        future.subscribe = Mock(return_value=ready)

        def finish(taken):
            self.assertIs(taken, body)
            events.append("finish")
            return future

        patcher = patch.object(wasmkeep, "IncomingBody", Mock(finish=Mock(side_effect=finish)), create=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        return request, body, stream, events

    def test_read_closure_returns_all_bytes_and_releases_children_first(self):
        request, _, _, events = self.incoming([b"one", b"", b"two", Err(wasmkeep.StreamError_Closed())])
        self.assertEqual(wasmkeep._read_all(request), b"onetwo")
        self.assertEqual(events, ["stream", "finish", "trailers"])

    def test_read_waits_for_the_trailers_and_releases_them_before_the_future(self):
        received = Resource("fields", [])
        request, _, _, events = self.incoming(
            [b"all", Err(wasmkeep.StreamError_Closed())], [None, Ok(Ok(received))]
        )
        received.events = events
        self.assertEqual(wasmkeep._read_all(request), b"all")
        self.assertEqual(events, ["stream", "finish", "block", "pollable", "fields", "trailers"])

    def test_failed_completion_does_not_return_the_body(self):
        for name, got in [
            ("the trailers report an error", Ok(Err("connection-terminated"))),
            ("the trailers were already taken", Err(None)),
            ("the trailers never came", None),
        ]:
            with self.subTest(name):
                request, _, _, events = self.incoming(
                    [b"partial", Err(wasmkeep.StreamError_Closed())], [got, got]
                )
                with self.assertRaises(wasmkeep._IncompleteBody):
                    wasmkeep._read_all(request)
                self.assertEqual(events[0:2], ["stream", "finish"])
                self.assertEqual(events[-1], "trailers")
                self.assertNotIn("body", events)

    def test_failed_read_does_not_return_partial_bytes_and_releases_resources(self):
        failure = Err("private read failure")
        request, _, _, events = self.incoming([b"partial", failure])
        with self.assertRaises(Err) as raised:
            wasmkeep._read_all(request)
        self.assertIs(raised.exception, failure)
        self.assertEqual(events, ["stream", "body"])

    def test_failed_stream_open_releases_body(self):
        request, body, _, events = self.incoming()
        body.stream.side_effect = Err("cannot open")
        with self.assertRaises(Err):
            wasmkeep._read_all(request)
        self.assertEqual(events, ["body"])

    def respond(self, failure_at=None):
        events = []
        stream = Resource("stream", events)
        stream.blocking_write_and_flush = Mock()
        body = Resource("body", events)
        body.write = Mock(return_value=stream)
        outgoing = Resource("response", events)
        outgoing.set_status_code = Mock()
        outgoing.body = Mock(return_value=body)
        outparam = Mock()
        finish = Mock(side_effect=lambda *_: events.append("finish"))
        targets = {
            "body": outgoing.body,
            "open": body.write,
            "write": stream.blocking_write_and_flush,
            "finish": finish,
        }
        failure = Err("private write failure")
        if failure_at:
            targets[failure_at].side_effect = failure
        with patch.object(wasmkeep, "Fields") as fields, patch.object(
            wasmkeep, "OutgoingResponse", return_value=outgoing
        ), patch.object(wasmkeep, "ResponseOutparam", outparam), patch.object(
            wasmkeep, "OutgoingBody", finish=finish
        ):
            fields.from_list.return_value = object()
            if failure_at:
                with self.assertRaises(Err) as raised:
                    wasmkeep._respond(object(), "hello")
                self.assertIs(raised.exception, failure)
            else:
                wasmkeep._respond(object(), "hello")
        return events, finish

    def test_a_header_the_host_refuses_is_left_out_and_logged(self):
        def append(name, value):
            if b"\n" in value:
                raise Err("invalid-syntax")
            kept.append((name, value))

        kept, log = [], io.StringIO()
        with patch.object(wasmkeep, "Fields") as fields, redirect_stderr(log):
            fields.from_list.side_effect = Err("invalid-syntax")
            fields.return_value.append = append
            wasmkeep._fields_of([("a", b"1"), ("x-bad", b"se\ncret"), ("b", b"2")])
        self.assertEqual(kept, [("a", b"1"), ("b", b"2")])
        self.assertEqual(log.getvalue(), "response header \"x-bad\" left out: not a header's name or value\n")

    def test_failed_write_drops_stream_then_body_without_finishing(self):
        events, finish = self.respond("write")
        self.assertEqual(events, ["stream", "body"])
        finish.assert_not_called()

    def test_failed_writer_open_drops_body(self):
        events, finish = self.respond("open")
        self.assertEqual(events, ["body"])
        finish.assert_not_called()

    def test_failed_body_open_drops_unsent_response(self):
        events, _ = self.respond("body")
        self.assertEqual(events, ["response"])

    def test_successful_write_finishes_after_dropping_stream(self):
        events, finish = self.respond()
        self.assertEqual(events, ["stream", "finish"])
        finish.assert_called_once()

    def test_finish_error_does_not_drop_consumed_body(self):
        events, finish = self.respond("finish")
        self.assertEqual(events, ["stream"])
        finish.assert_called_once()

    def test_handler_exception_has_generic_body_and_logs_detail(self):
        class Broken(wasmkeep.Actor):
            def fetch(self, req):
                raise RuntimeError("sdk-test-secret=do-not-expose")

        request, _, _, events = self.incoming()
        _, handler = Broken.exports()
        log = io.StringIO()
        with patch.object(wasmkeep, "Request"), patch.object(wasmkeep, "_respond") as respond, redirect_stderr(log):
            handler().handle(request, object())
        response = respond.call_args.args[1]
        self.assertEqual((response.status, response.body), (500, "actor error\n"))
        self.assertIn("RuntimeError: sdk-test-secret=do-not-expose", log.getvalue())
        self.assertEqual(events, ["request"])

    def test_response_failure_still_drops_request(self):
        request, _, _, events = self.incoming()
        _, handler = wasmkeep.Actor.exports()
        with patch.object(wasmkeep, "Request"), patch.object(wasmkeep, "_respond", side_effect=Err("write")):
            with self.assertRaises(Err):
                handler().handle(request, object())
        self.assertEqual(events, ["request"])

    def test_read_failure_in_handler_drops_headers_stream_body_and_request(self):
        class Reads(wasmkeep.Actor):
            def fetch(self, req):
                return req.bytes()

        request, _, _, events = self.incoming([b"partial", Err("private read failure")])
        fields = Resource("headers", events)
        fields.entries = Mock(return_value=[])
        request.method = Mock(return_value=type("Method_Post", (), {})())
        request.path_with_query = Mock(return_value="/")
        request.authority = Mock(return_value=None)
        request.headers = Mock(return_value=fields)
        _, handler = Reads.exports()
        with patch.object(wasmkeep, "_respond") as respond, redirect_stderr(io.StringIO()):
            handler().handle(request, object())
        response = respond.call_args.args[1]
        self.assertEqual((response.status, response.body), (500, "actor error\n"))
        self.assertEqual(events, ["headers", "stream", "body", "request"])

    def test_request_conversion_failure_drops_headers_before_request(self):
        request, _, _, events = self.incoming()
        fields = Resource("headers", events)
        fields.entries = Mock(side_effect=Err("headers failed"))
        request.method = Mock(return_value=type("Method_Get", (), {})())
        request.path_with_query = Mock(return_value="/")
        request.authority = Mock(return_value=None)
        request.headers = Mock(return_value=fields)
        _, handler = wasmkeep.Actor.exports()
        with patch.object(wasmkeep, "_respond") as respond, redirect_stderr(io.StringIO()):
            handler().handle(request, object())
        self.assertEqual(respond.call_args.args[1].status, 500)
        self.assertEqual(events, ["headers", "request"])


if __name__ == "__main__":
    unittest.main()
