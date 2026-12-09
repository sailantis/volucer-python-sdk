"""The gRPC dispatcher: framing, message binding and status mapping.

There is no protobuf runtime in most of these tests -- a message is any class with the two methods
protobuf's runtime provides and a no-argument constructor. :class:`RealProtobufTest` is the one that
proves a ``protoc``-generated class satisfies that shape, and it skips when protobuf is absent (CI
has only the standard library, by the SDK's own rule).
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from volucer_worker import grpc
from volucer_worker.grpc import (
    Context,
    GrpcStatusException,
    ServiceDispatcher,
    ServiceMethod,
    frame,
    unframe,
)
from volucer_worker.message import Request


class FakeMessage:
    """A stand-in for a protoc-generated message: no protobuf needed, same wire shape."""

    def __init__(self, payload: bytes = b"") -> None:
        self.payload = payload

    def ParseFromString(self, data: bytes) -> None:
        self.payload = data

    def SerializeToString(self) -> bytes:
        return self.payload


class ReplyMessage(FakeMessage):
    """A distinct reply type, so ``isinstance`` checks are meaningful."""


class RequestMessage(FakeMessage):
    pass


class RequiresAnArgument:
    """Message-shaped except for the one thing that matters: it cannot be built empty."""

    def __init__(self, required: str) -> None:
        self.required = required

    def ParseFromString(self, data: bytes) -> None:
        self.required = data.decode()

    def SerializeToString(self) -> bytes:
        return self.required.encode()


class RequiresAnArgumentHandler:
    def hello(self, ctx: Context, request: RequiresAnArgument) -> RequiresAnArgument:
        return request


class EchoService:
    """A handler whose RPC methods are the ones with the right shape."""

    def __init__(self) -> None:
        self.seen: list[Context] = []

    def SayHello(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
        self.seen.append(ctx)
        return ReplyMessage(b"hello:" + request.payload)

    def Helper(self) -> None:
        """Not an RPC method: no parameters."""


class FailingService:
    def NotFound(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
        raise GrpcStatusException.not_found("no such thing")

    def Boom(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
        raise RuntimeError("a connection string: postgres://user:secret@db")

    def WrongReplyType(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
        return "not a message"  # type: ignore[return-value]

    def BadSignature(self, ctx: Context) -> ReplyMessage:
        """Only one parameter: not an RPC method, so it is skipped rather than dispatched."""
        return ReplyMessage(b"")


def call_request(
    uri: str,
    body: bytes = b"",
    headers: list[tuple[str, str]] | None = None,
    remote_addr: str = "192.0.2.10",
    https: bool = True,
) -> Request:
    sent = [("content-type", "application/grpc+proto")]
    sent.extend(headers or [])
    return Request(
        method="POST",
        uri=uri,
        headers=sent,
        body=body,
        remote_addr=remote_addr,
        https=https,
    )


def make(resolver=lambda cls: cls(), **kwargs) -> ServiceDispatcher:
    return ServiceDispatcher(resolver, **kwargs)


class FramerTest(unittest.TestCase):
    def test_a_framed_message_round_trips(self) -> None:
        self.assertEqual(b"abc", unframe(frame(b"abc")))
        self.assertEqual(b"\x00\x00\x00\x00\x03abc", frame(b"abc"))

    def test_an_empty_body_is_the_default_message(self) -> None:
        self.assertEqual(b"", unframe(b""))

    def test_a_truncated_header_is_invalid_argument(self) -> None:
        with self.assertRaises(GrpcStatusException) as caught:
            unframe(b"\x00\x00")
        self.assertEqual(grpc.status.INVALID_ARGUMENT, caught.exception.status)

    def test_the_compressed_flag_is_unimplemented(self) -> None:
        with self.assertRaises(GrpcStatusException) as caught:
            unframe(b"\x01\x00\x00\x00\x00")
        self.assertEqual(grpc.status.UNIMPLEMENTED, caught.exception.status)

    def test_a_declared_length_that_does_not_match_is_invalid_argument(self) -> None:
        with self.assertRaises(GrpcStatusException) as caught:
            unframe(b"\x00\x00\x00\x00\x05ab")
        self.assertEqual(grpc.status.INVALID_ARGUMENT, caught.exception.status)
        self.assertIn("declares 5", str(caught.exception))

    def test_a_compressed_reply_is_never_produced(self) -> None:
        self.assertEqual(0, frame(b"x")[0])


class DispatchTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dispatcher = make()
        self.dispatcher.service("test.Echo", EchoService)

    def test_registration_is_reported(self) -> None:
        self.assertTrue(self.dispatcher.has("test.Echo"))
        self.assertFalse(self.dispatcher.has("test.Missing"))
        self.assertEqual(["test.Echo"], self.dispatcher.services())

    def test_a_good_call_is_ok_and_the_reply_is_framed(self) -> None:
        reply = self.dispatcher.handle(call_request("/test.Echo/SayHello", frame(b"abc")))
        self.assertTrue(reply.is_ok, f"status {reply.status} {reply.status_name}")
        self.assertEqual(frame(b"hello:abc"), reply.payload)

    def test_metadata_reaches_the_handler(self) -> None:
        handler = EchoService()
        dispatcher = make()
        dispatcher.service("test.Echo", handler)

        dispatcher.handle(
            call_request("/test.Echo/SayHello", frame(b"z"), [("x-trace", "abc123")])
        )

        ctx = handler.seen[0]
        self.assertEqual("abc123", ctx.metadata_value("x-trace"))
        self.assertEqual("192.0.2.10", ctx.peer_address)
        self.assertTrue(ctx.is_secure)

    def test_the_http_envelope_is_not_metadata(self) -> None:
        handler = EchoService()
        dispatcher = make()
        dispatcher.service("test.Echo", handler)

        dispatcher.handle(
            call_request(
                "/test.Echo/SayHello",
                frame(b"z"),
                [("content-length", "7"), ("user-agent", "grpc-python/1.0"), ("x-real", "1")],
            )
        )

        self.assertEqual({"x-real": "1"}, handler.seen[0].metadata)

    def test_an_unregistered_service_is_unimplemented(self) -> None:
        reply = self.dispatcher.handle(call_request("/other.Service/SayHello", b""))
        self.assertEqual(grpc.status.UNIMPLEMENTED, reply.status)
        self.assertIn("test.Echo", reply.reason, "the message names what is registered")

    def test_an_unregistered_method_is_unimplemented(self) -> None:
        reply = self.dispatcher.handle(call_request("/test.Echo/NoSuchMethod", b""))
        self.assertEqual(grpc.status.UNIMPLEMENTED, reply.status)
        self.assertIn("SayHello", reply.reason, "the message names what is implemented")

    def test_a_path_that_is_not_a_call_is_invalid_argument(self) -> None:
        reply = self.dispatcher.handle(call_request("/not-a-path", b""))
        self.assertEqual(grpc.status.INVALID_ARGUMENT, reply.status)

    def test_an_unframed_body_is_invalid_argument(self) -> None:
        reply = self.dispatcher.handle(call_request("/test.Echo/SayHello", b"not-a-frame"))
        self.assertEqual(grpc.status.INVALID_ARGUMENT, reply.status)

    def test_an_empty_body_is_the_default_message(self) -> None:
        reply = self.dispatcher.handle(call_request("/test.Echo/SayHello", b""))
        self.assertTrue(reply.is_ok)
        self.assertEqual(frame(b"hello:"), reply.payload)

    def test_a_status_exception_carries_its_code_and_message(self) -> None:
        dispatcher = make()
        dispatcher.service("test.Fail", FailingService)

        reply = dispatcher.handle(call_request("/test.Fail/NotFound", frame(b"x")))

        self.assertEqual(grpc.status.NOT_FOUND, reply.status)
        self.assertEqual("no such thing", reply.reason)

    def test_an_unexpected_exception_is_internal_and_hides_the_detail(self) -> None:
        reported: list[tuple[str, BaseException]] = []
        dispatcher = make(report=lambda message, error: reported.append((message, error)))
        dispatcher.service("test.Fail", FailingService)

        reply = dispatcher.handle(call_request("/test.Fail/Boom", frame(b"x")))

        self.assertEqual(grpc.status.INTERNAL, reply.status)
        self.assertEqual("the application failed while serving this call", reply.reason)
        self.assertNotIn("postgres", reply.reason, "the exception message never reaches the client")
        self.assertEqual(1, len(reported))
        self.assertIn("postgres", reported[0][0], "but it does reach the reporter")

    def test_a_reply_of_the_wrong_type_is_internal(self) -> None:
        dispatcher = make()
        dispatcher.service("test.Fail", FailingService)

        reply = dispatcher.handle(call_request("/test.Fail/WrongReplyType", frame(b"x")))

        self.assertEqual(grpc.status.INTERNAL, reply.status)
        self.assertIn("ReplyMessage", reply.reason)

    def test_a_handler_with_no_rpc_method_is_refused_at_registration(self) -> None:
        class NoRpcs:
            def __init__(self) -> None:
                self.value = 1

            def helper(self) -> None:
                """Not an RPC method: no parameters."""

            def _private(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
                return ReplyMessage(b"")

        with self.assertRaises(ValueError) as caught:
            make().service("test.Bad", NoRpcs())
        self.assertIn("no RPC method", str(caught.exception))

    def test_a_private_method_is_not_an_rpc_method(self) -> None:
        class WithPrivate:
            def __hidden(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
                return ReplyMessage(b"")

        with self.assertRaises(ValueError):
            make().service("test.Hidden", WithPrivate())

    def test_the_resolver_builds_a_class_handler(self) -> None:
        seen: list[type] = []

        def resolver(cls: type) -> object:
            seen.append(cls)
            return cls()

        dispatcher = make(resolver=resolver)
        dispatcher.service("test.Echo", EchoService)

        self.assertEqual([EchoService], seen, "the resolver is called at registration")
        dispatcher.handle(call_request("/test.Echo/SayHello", frame(b"x")))
        self.assertEqual([EchoService], seen, "and not again per call")

    def test_an_instance_handler_is_used_as_is(self) -> None:
        instance = EchoService()
        dispatcher = make()
        dispatcher.service("test.Echo", instance)

        reply = dispatcher.handle(call_request("/test.Echo/SayHello", frame(b"y")))

        self.assertTrue(reply.is_ok)
        self.assertEqual(1, len(instance.seen))

    def test_a_resolver_that_returns_the_wrong_type_is_refused(self) -> None:
        with self.assertRaises(RuntimeError) as caught:
            make(resolver=lambda cls: object()).service("test.Echo", EchoService)
        self.assertIn("instance of it", str(caught.exception))

    def test_a_reporter_that_raises_does_not_escape_handle(self) -> None:
        """``handle()`` must never raise, so a broken reporter cannot become the failure."""

        def broken_reporter(message: str, error: BaseException) -> None:
            raise OSError("the log destination is gone")

        dispatcher = make(report=broken_reporter)
        dispatcher.service("test.Fail", FailingService)

        reply = dispatcher.handle(call_request("/test.Fail/Boom", frame(b"x")))

        self.assertEqual(grpc.status.INTERNAL, reply.status)

    def test_handle_never_raises(self) -> None:
        broken = make(resolver=lambda cls: (_ for _ in ()).throw(RuntimeError("nope")))

        with self.assertRaises(RuntimeError):
            broken.service("test.Echo", EchoService)

        reply = self.dispatcher.handle(call_request("/test.Echo/SayHello", b"\x00\x00"))
        self.assertEqual(grpc.status.INVALID_ARGUMENT, reply.status)


class ServiceMethodTest(unittest.TestCase):
    def test_a_well_formed_method_binds(self) -> None:
        bound = ServiceMethod.from_method(EchoService(), "SayHello")

        self.assertIsNotNone(bound)
        assert bound is not None
        self.assertEqual(RequestMessage, bound.request_class)
        self.assertEqual(ReplyMessage, bound.reply_class)

    def test_a_wrong_arity_does_not_bind(self) -> None:
        self.assertIsNone(ServiceMethod.from_method(FailingService(), "BadSignature"))

    def test_an_unannotated_method_does_not_bind(self) -> None:
        class Unannotated:
            def hello(self, ctx, request):
                return None

        self.assertIsNone(ServiceMethod.from_method(Unannotated(), "hello"))

    def test_a_class_that_is_not_a_message_does_not_bind(self) -> None:
        """The no-argument-constructor rule is what rejects this, so assert that rule directly.

        An inner class would not do: the module has ``from __future__ import annotations``, so the
        hints are strings, and ``get_type_hints`` would raise ``NameError`` on a class declared in a
        function body -- the method would be rejected for the wrong reason and the constructor check
        could be deleted without the test noticing.
        """
        from volucer_worker.grpc.method import _is_message_class

        self.assertFalse(_is_message_class(RequiresAnArgument))
        self.assertTrue(
            _is_message_class(FakeMessage), "a no-argument message class is accepted"
        )

    def test_a_handler_naming_a_class_that_is_not_a_message_does_not_bind(self) -> None:
        self.assertIsNone(ServiceMethod.from_method(RequiresAnArgumentHandler(), "hello"))


class RegistryTest(unittest.TestCase):
    def test_a_project_with_no_file_is_unchanged(self) -> None:
        dispatcher = make()

        with tempfile.TemporaryDirectory() as root:
            self.assertIs(dispatcher, grpc.load(dispatcher, root))

        self.assertEqual([], dispatcher.services())

    def test_a_file_registers_services(self) -> None:
        dispatcher = make()

        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, grpc.FILE)
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(
                    "from test_grpc import EchoService\n"
                    "def register(rpc):\n"
                    "    rpc.service('file.Echo', EchoService)\n"
                )

            import sys

            sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
            grpc.load(dispatcher, root)

        self.assertTrue(dispatcher.has("file.Echo"))

    def test_a_file_using_dataclasses_and_future_annotations_loads(self) -> None:
        """A `sys.modules`-free import breaks anything that resolves a class by `cls.__module__`.

        `dataclasses` does exactly that when annotations are strings, which they are in a file with
        `from __future__ import annotations`. The failure would be an `AttributeError` on `None` at
        worker startup, with nothing to say about the file that caused it.
        """
        dispatcher = make()

        with tempfile.TemporaryDirectory() as root:
            with open(os.path.join(root, grpc.FILE), "w", encoding="utf-8") as handle:
                handle.write(
                    "from __future__ import annotations\n"
                    "from dataclasses import dataclass\n"
                    "\n"
                    "@dataclass\n"
                    "class Holder:\n"
                    "    name: str = ''\n"
                    "\n"
                    "from test_grpc import EchoService\n"
                    "\n"
                    "def register(rpc):\n"
                    "    rpc.service('dc.Echo', EchoService())\n"
                )

            import sys

            sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
            grpc.load(dispatcher, root)

        self.assertTrue(dispatcher.has("dc.Echo"))

    def test_a_file_without_a_callable_is_refused(self) -> None:
        dispatcher = make()

        with tempfile.TemporaryDirectory() as root:
            with open(os.path.join(root, grpc.FILE), "w", encoding="utf-8") as handle:
                handle.write("SOMETHING = 1\n")

            with self.assertRaises(RuntimeError) as caught:
                grpc.load(dispatcher, root)

        self.assertIn(grpc.FILE, str(caught.exception))

    def test_from_callable_applies_the_same_shape(self) -> None:
        dispatcher = grpc.from_callable(
            make(), lambda rpc: rpc.service("inline.Echo", EchoService())
        )
        self.assertTrue(dispatcher.has("inline.Echo"))


class GrpcResponseTest(unittest.TestCase):
    def test_a_success_is_a_200_with_a_status_header(self) -> None:
        response = grpc.GrpcResponse.message(frame(b"ab")).to_response()

        self.assertEqual(200, response.status)
        self.assertEqual(
            [("Content-Type", "application/grpc+proto"), ("grpc-status", "0")], response.headers
        )
        self.assertEqual(frame(b"ab"), response.body)

    def test_a_failure_carries_its_reason(self) -> None:
        response = grpc.GrpcResponse.fail(grpc.status.NOT_FOUND, "gone").to_response()

        self.assertEqual(200, response.status, "a gRPC failure is still a 200")
        self.assertIn(("grpc-status", "5"), response.headers)
        self.assertIn(("grpc-message", "gone"), response.headers)
        self.assertEqual(b"", response.body)

    def test_no_reason_means_no_message_header(self) -> None:
        response = grpc.GrpcResponse.fail(grpc.status.INTERNAL).to_response()

        self.assertNotIn("grpc-message", [name for name, _ in response.headers])

    def test_the_normaliser_accepts_a_grpc_response(self) -> None:
        from volucer_worker.worker import _normalise

        response = _normalise(grpc.GrpcResponse.message(b"payload"))

        self.assertEqual(200, response.status)
        self.assertEqual(b"payload", response.body)

    def test_the_normaliser_reaches_a_grpc_worker(self) -> None:
        """A handler's GrpcResponse is a wire response, which :mod:`tests.test_grpc_wire` drives
        through the real loop. Kept here as the assertion the normaliser depends on."""
        self.assertEqual(200, grpc.GrpcResponse.ok().to_response().status)


class RealProtobufTest(unittest.TestCase):
    """A ``protoc``-generated class satisfies the shape the dispatcher detects."""

    def setUp(self) -> None:
        try:
            from google.protobuf import descriptor_pb2
        except ImportError:  # pragma: no cover - CI has no protobuf
            self.skipTest("protobuf is not installed")

        self.message_module = descriptor_pb2
        self.message_class = descriptor_pb2.FileDescriptorProto

    def test_a_generated_class_is_detected_as_a_message(self) -> None:
        from volucer_worker.grpc.method import _is_message_class

        self.assertTrue(_is_message_class(self.message_class))

    def test_a_generated_message_round_trips_through_the_dispatcher(self) -> None:
        message_class = self.message_class

        class Service:
            def Rename(
                self, ctx: Context, request: message_class  # type: ignore[valid-type]
            ) -> message_class:  # type: ignore[valid-type]
                reply = message_class()
                reply.ParseFromString(request.SerializeToString())
                reply.name = request.name.upper()
                return reply

        Service.Rename.__annotations__["request"] = message_class
        Service.Rename.__annotations__["return"] = message_class

        dispatcher = make()
        dispatcher.service("test.Real", Service)

        request = message_class()
        request.name = "abc.proto"
        request.ParseFromString(request.SerializeToString())

        reply = dispatcher.handle(
            call_request("/test.Real/Rename", frame(request.SerializeToString()))
        )

        self.assertTrue(reply.is_ok, f"status {reply.status} {reply.reason}")

        decoded = message_class()
        decoded.ParseFromString(unframe(reply.payload))
        self.assertEqual("ABC.PROTO", decoded.name)

    def test_an_empty_generated_message_is_a_valid_frame(self) -> None:
        self.assertEqual(b"", self.message_class().SerializeToString())


class DescriptorFallbackTest(unittest.TestCase):
    """Annotations first, the descriptor when they cannot be read.

    These are the two shapes that used to register nothing, or raise while registering: a message
    class imported only under ``TYPE_CHECKING``, and one whose module-level name is rebound away. Both
    read perfectly to a type checker, and neither can be resolved at runtime -- so the schema is taken
    from the ``.proto`` the application already loaded.

    They skip without protobuf, because the fallback *is* the descriptor and a project with no codec
    has nothing to fall back to. That is also the guarantee they must not break: the annotation path
    still needs no protobuf, which :class:`tests.test_grpc.RealProtobufTest` and the no-protobuf run
    both cover.
    """

    def setUp(self) -> None:
        try:
            from google.protobuf import descriptor_pool
        except ImportError:  # pragma: no cover - CI's unit job has no protobuf
            self.skipTest("protobuf is not installed")

        self.root = Path(__file__).resolve().parents[1]
        for candidate in (self.root / "examples" / "gen", self.root / "tests"):
            if str(candidate) not in sys.path:
                sys.path.insert(0, str(candidate))

        try:
            # The descriptor pool only knows the service once the generated module has been imported;
            # requiring it is what registers it, which is what a worker's startup does by loading the
            # application.
            import examples.grpc_pb2  # noqa: F401
        except ImportError:
            self.skipTest("examples/grpc_pb2.py has not been generated")

        if descriptor_pool.Default().FindServiceByName("greeter.v1.Greeter") is None:
            self.skipTest("the generated module did not register greeter.v1.Greeter")

    def _register(self, module_name: str, class_name: str) -> tuple[ServiceDispatcher, object]:
        module = __import__(module_name)
        dispatcher = make()
        dispatcher.service("greeter.v1.Greeter", getattr(module, class_name)())
        return dispatcher, module

    def test_a_type_checking_only_import_binds_through_the_descriptor(self) -> None:
        dispatcher, _ = self._register("grpc_typing_fixtures", "TypeCheckingOnly")

        self.assertTrue(dispatcher.has("greeter.v1.Greeter"))

        reply = dispatcher.handle(call_request("/greeter.v1.Greeter/SayHello", frame(b"")))
        self.assertTrue(reply.is_ok, f"status {reply.status} {reply.reason}")

        from examples.grpc_pb2 import HelloReply

        decoded = HelloReply()
        decoded.ParseFromString(unframe(reply.payload))
        self.assertIn("TYPE_CHECKING-only", decoded.message)

    def test_a_rebound_name_binds_through_the_descriptor(self) -> None:
        dispatcher, _ = self._register("grpc_typing_fixtures", "ReboundName")

        self.assertTrue(dispatcher.has("greeter.v1.Greeter"))

        reply = dispatcher.handle(call_request("/greeter.v1.Greeter/SayHello", frame(b"")))
        self.assertTrue(reply.is_ok, f"status {reply.status} {reply.reason}")

    def test_resolvable_annotations_still_win_over_the_descriptor(self) -> None:
        """The fallback must not change the default path: an annotated handler uses its annotations.

        Proven by giving the descriptor-visible method a *different* message class than its
        annotations name -- if the annotations were consulted, the reply is accepted; if the
        descriptor were, the reply would fail the return-type check.
        """

        class Annotated:
            def SayHello(self, ctx: Context, request: RequestMessage) -> ReplyMessage:
                return ReplyMessage(b"from annotations")

        dispatcher = make()
        dispatcher.service("greeter.v1.Greeter", Annotated())

        reply = dispatcher.handle(call_request("/greeter.v1.Greeter/SayHello", frame(b"")))

        self.assertTrue(reply.is_ok, f"status {reply.status} {reply.reason}")
        self.assertEqual(frame(b"from annotations"), reply.payload)

    def test_a_service_the_descriptor_does_not_know_is_still_skipped(self) -> None:
        class Stub:
            def SayHello(self, ctx, request: RequestMessage) -> ReplyMessage:
                return request

        Stub.SayHello.__annotations__ = {"request": "Gone", "return": "Gone"}

        with self.assertRaises(ValueError):
            make().service("no.such.Service", Stub())

    def test_no_protobuf_means_no_fallback_rather_than_an_error(self) -> None:
        """With protobuf unavailable, an unresolvable handler is skipped, not fatal."""

        class Unresolvable:
            def SayHello(self, ctx, request) -> ReplyMessage:
                return request

        Unresolvable.SayHello.__annotations__ = {"request": "Gone", "return": "Gone"}

        with mock.patch.dict(sys.modules, {"google": None, "google.protobuf": None}):
            with self.assertRaises(ValueError):
                make().service("greeter.v1.Greeter", Unresolvable())


if __name__ == "__main__":
    unittest.main()
