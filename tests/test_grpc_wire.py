"""A gRPC call driven through the real worker loop, over the in-memory channel.

:mod:`tests.test_grpc` tests the dispatcher directly, which is where the status mapping lives. This
file is the other half: it proves the *loop* builds the ``RESPONSE`` a client reads, with
``grpc-status`` in the head and the framed body in a ``BODY`` frame.

That distinction is not academic. Until this file existed, ``on_grpc`` was never exercised, and both
the README's example and the handler's return value raised ``ProtocolError`` because the normaliser
did not know ``GrpcResponse``. A dispatcher test alone would not have caught it -- the bug was in the
boundary between the two.
"""

from __future__ import annotations

import unittest

from volucer_worker import protocol
from volucer_worker.message import Response

from .test_grpc import EchoService, FailingService, frame, make
from .test_worker import Channel, worker_for


def _no_page(request, worker):
    """An HTTP handler for a worker that serves no pages."""
    return Response.text("this worker has no HTTP routes\n", 404)


def grpc_request(uri: str, body: bytes = b"", request_id: int = 1) -> Channel:
    return Channel().hello().request(
        request_id,
        method="POST",
        uri=uri,
        headers=[("content-type", "application/grpc+proto")],
        body=body,
        https=True,
    )


def served(channel: Channel, handler, grpc_handler=None) -> list[tuple[protocol.Header, dict | bytes]]:
    """Run the loop with an HTTP handler and, separately, a gRPC one.

    The two are registered separately because that is the design: a call never falls through to the
    page handler, so a worker serving both registers both and calls ``run`` once.
    """
    worker = worker_for(channel)
    if grpc_handler is not None:
        worker.on_grpc(grpc_handler)
    worker.run(handler)
    return channel.frames()


def head(frames: list[tuple[protocol.Header, dict | bytes]]) -> dict:
    heads = [payload for header, payload in frames if header.message_type == protocol.RESPONSE]
    assert len(heads) == 1, f"expected one RESPONSE, got {len(heads)}"
    return heads[0]


def bodies(frames: list[tuple[protocol.Header, dict | bytes]]) -> list[bytes]:
    return [payload for header, payload in frames if header.message_type == protocol.BODY]


def header_values(head: dict, name: str) -> list[str]:
    return [value for key, value in head["headers"] if key.lower() == name.lower()]


class GrpcWireTest(unittest.TestCase):
    def test_a_call_is_a_200_with_the_status_in_a_header(self) -> None:
        dispatcher = make()
        dispatcher.service("test.Echo", EchoService)

        frames = served(
            grpc_request("/test.Echo/SayHello", frame(b"abc")),
            _no_page,
            lambda request, worker: dispatcher.handle(request),
        )

        response = head(frames)
        self.assertEqual(200, response["status"], "a gRPC reply is always HTTP 200")
        self.assertEqual(["0"], header_values(response, "grpc-status"))
        self.assertEqual(["application/grpc+proto"], header_values(response, "content-type"))
        self.assertEqual([], header_values(response, "grpc-message"), "no reason, no header")
        self.assertEqual([frame(b"hello:abc")], bodies(frames))

    def test_a_failure_is_a_200_with_a_status_and_a_message(self) -> None:
        dispatcher = make()
        dispatcher.service("test.Fail", FailingService)

        frames = served(
            grpc_request("/test.Fail/NotFound", frame(b"x")),
            _no_page,
            lambda request, worker: dispatcher.handle(request),
        )

        response = head(frames)
        self.assertEqual(200, response["status"], "a gRPC failure is still a 200")
        self.assertEqual(["5"], header_values(response, "grpc-status"))
        self.assertEqual(["no such thing"], header_values(response, "grpc-message"))
        self.assertEqual([], bodies(frames), "a failed call carries no message")

    def test_an_unhandled_grpc_call_is_unimplemented_not_a_500(self) -> None:
        frames = served(
            grpc_request("/test.Echo/SayHello", frame(b"x")),
            lambda request, worker: Response.text("a page", 200),
        )

        # The worker has an HTTP handler but no gRPC one, so the call is refused by name rather
        # than by serving it the page.
        response = head(frames)
        self.assertEqual(["12"], header_values(response, "grpc-status"))

    def test_a_handler_that_raises_answers_internal_on_grpc(self) -> None:
        def handler(request, worker):
            raise RuntimeError("boom")

        frames = served(grpc_request("/test.Echo/SayHello", frame(b"x")), _no_page, handler)

        response = head(frames)
        self.assertEqual(
            200, response["status"], "a raised exception must not become an HTTP 500 on a call"
        )
        self.assertEqual(["13"], header_values(response, "grpc-status"))
        self.assertEqual(
            ["the application failed while serving this call"],
            header_values(response, "grpc-message"),
            "the exception message never reaches the client",
        )

    def test_a_bytes_reply_from_a_hand_rolled_handler_is_a_framed_message(self) -> None:
        frames = served(
            grpc_request("/test.Echo/SayHello", frame(b"x")),
            _no_page,
            lambda request, worker: frame(b"raw"),
        )

        response = head(frames)
        self.assertEqual(["0"], header_values(response, "grpc-status"))
        self.assertEqual([frame(b"raw")], bodies(frames))

    def test_none_from_a_hand_rolled_handler_is_an_empty_success_not_an_empty_page(self) -> None:
        frames = served(
            grpc_request("/test.Echo/SayHello", frame(b"x")), _no_page, lambda request, worker: None
        )

        response = head(frames)
        self.assertEqual(
            ["0"], header_values(response, "grpc-status"), "None means success, not an empty page"
        )
        self.assertEqual([], bodies(frames))

    def test_a_reply_that_is_not_a_grpc_shape_is_internal(self) -> None:
        frames = served(
            grpc_request("/test.Echo/SayHello", frame(b"x")),
            _no_page,
            lambda request, worker: {"not": "a reply"},
        )

        response = head(frames)
        self.assertEqual(200, response["status"])
        self.assertEqual(["13"], header_values(response, "grpc-status"))
        self.assertEqual(
            ["the application failed while serving this call"], header_values(response, "grpc-message")
        )

    def test_a_page_request_still_reaches_the_http_handler(self) -> None:
        channel = (
            Channel()
            .hello()
            .request(1, method="GET", uri="/items", headers=[("accept", "text/html")])
        )

        frames = served(channel, lambda request, worker: Response.html(f"<p>{request.path}</p>"))

        response = head(frames)
        self.assertEqual(200, response["status"])
        self.assertEqual([], header_values(response, "grpc-status"))
        self.assertEqual([b"<p>/items</p>"], bodies(frames))

    def test_the_two_protocols_are_served_by_one_worker(self) -> None:
        """The whole point of the design: one loop, both kinds of request."""
        dispatcher = make()
        dispatcher.service("test.Echo", EchoService())

        channel = (
            Channel()
            .hello()
            .request(
                1,
                method="POST",
                uri="/test.Echo/SayHello",
                headers=[("content-type", "application/grpc+proto")],
                body=frame(b"one"),
            )
            .request(2, method="GET", uri="/page")
        )

        def handler(request, worker):
            return Response.text(f"page {request.path}")

        frames = served(channel, handler, lambda request, worker: dispatcher.handle(request))

        responses = [payload for header, payload in frames if header.message_type == protocol.RESPONSE]
        self.assertEqual(2, len(responses), "one reply per request, whichever kind it was")

        # The call is answered by the dispatcher and the page by the HTTP handler -- so the first
        # reply carries grpc-status and a framed message, and the second is the page's text.
        self.assertEqual(["0"], header_values(responses[0], "grpc-status"))
        self.assertEqual(["application/grpc+proto"], header_values(responses[0], "content-type"))
        self.assertIn(b"hello:one", b"".join(bodies(frames)))
        self.assertEqual(["text/plain; charset=utf-8"], header_values(responses[1], "content-type"))
        self.assertIn(b"page /page", b"".join(bodies(frames)))
