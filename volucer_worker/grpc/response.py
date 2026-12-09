"""One gRPC outcome: the status a client reads, and the framed body it decodes.

This lives in a module of its own rather than in the package's ``__init__`` so the dispatcher can
import it without importing the package, which would be a cycle: the dispatcher produces a
``GrpcResponse`` and the package re-exports the dispatcher.
"""

from __future__ import annotations

from typing import Any

from . import status
from .status import NAMES


class GrpcResponse:
    """A gRPC outcome: a status, the framed body, and a reason for a developer.

    ``payload`` is the **body**: the raw, length-delimited framed bytes the client receives. The
    server never parses or re-frames it, so a handler owns the framing entirely -- write the
    compression flag and the big-endian length yourself, or let
    :meth:`~volucer_worker.grpc.dispatcher.ServiceDispatcher.handle` frame a message for you.

    A handler registered with ``Worker.on_grpc`` returns one of these; a handler registered on a
    ``ServiceDispatcher`` returns a message and never sees one.
    """

    __slots__ = ("status", "payload", "reason", "content_type")

    def __init__(
        self,
        status: int = status.OK,
        payload: bytes = b"",
        reason: str = "",
        content_type: str = "application/grpc+proto",
    ) -> None:
        self.status = status
        self.payload = payload
        self.reason = reason
        self.content_type = content_type

    @classmethod
    def message(
        cls, payload: bytes, content_type: str = "application/grpc+proto"
    ) -> "GrpcResponse":
        """A successful call carrying ``payload`` -- the framed bytes a client will decode."""
        return cls(status.OK, payload, "", content_type)

    @classmethod
    def ok(cls, content_type: str = "application/grpc+proto") -> "GrpcResponse":
        """A successful call with no payload."""
        return cls(status.OK, b"", "", content_type)

    @classmethod
    def fail(cls, status: int, reason: str = "") -> "GrpcResponse":
        """A failed call, with ``reason`` as the sentence a developer will read.

        ``reason`` is **not** payload bytes, and there are none: a failed call carries no message.
        The server percent-encodes the sentence into the ``grpc-message`` trailer, so it may contain
        spaces, quotes and newlines.
        """
        return cls(status, b"", reason)

    @property
    def is_ok(self) -> bool:
        return self.status == status.OK

    @property
    def status_name(self) -> str:
        return NAMES.get(self.status, "")

    def to_response(self) -> Any:
        """The protocol response that carries this outcome.

        A gRPC reply is a ``RESPONSE`` head with three unusual properties, and they are the reason
        this method exists rather than a caller building one: the HTTP status is always ``200``
        (the outcome is in ``grpc-status``, which the server moves into the trailers), the content
        type is the call's rather than the application's, and ``grpc-message`` is **absent** when
        there is no reason -- an empty one and an absent one mean the same thing to a client, and
        only one of them is true of a call that has nothing to say.
        """
        from ..message import Response

        headers = [("Content-Type", self.content_type), ("grpc-status", str(self.status))]
        if self.reason != "":
            headers.append(("grpc-message", self.reason))

        return Response(200, headers, self.payload)
