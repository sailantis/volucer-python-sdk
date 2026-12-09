"""Handlers whose message classes cannot be resolved at runtime.

Both read perfectly to a type checker and fail to a dispatcher that only looks at annotations, which
is why the dispatcher will fall back to the service descriptor when it can. They are a file of their
own rather than classes inside a test method because the *module* is what makes the annotation
unresolvable -- and because a class body evaluates its annotations eagerly, so a fixture written
inside a function would be testing something else entirely.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover - the point of the fixture
    from examples.grpc_pb2 import HelloReply, HelloRequest


class TypeCheckingOnly:
    """The standard pattern for not importing protobuf at runtime."""

    def SayHello(self, ctx, request: HelloRequest) -> HelloReply:
        from examples.grpc_pb2 import HelloReply as Reply

        return Reply(message="Hello from a TYPE_CHECKING-only import")


def _bound_and_deleted() -> type:
    """A handler whose annotation names are deleted once the class exists.

    Written as a factory so the ``del`` cannot be confused with anything a reader is meant to keep;
    what matters is that ``__annotations__`` still holds the names as strings while the names
    themselves are gone from the module namespace.
    """
    from examples.grpc_pb2 import HelloReply, HelloRequest

    class ReboundName:
        def SayHello(self, ctx, request: HelloRequest) -> HelloReply:
            from examples.grpc_pb2 import HelloReply as Reply

            return Reply(message="Hello from a rebound name")

    del HelloRequest, HelloReply

    return ReboundName


ReboundName = _bound_and_deleted()
