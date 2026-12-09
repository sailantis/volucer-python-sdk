"""gRPC's message framing: one compression-flag byte, a big-endian ``u32`` length, then that many
bytes.

Volucer deliberately does not parse gRPC. It routes a call by path, hands the worker the framed body
the client sent, and relays the framed body the worker returns. So the framing has to be undone
somewhere before a protobuf message can be parsed, and redone before a reply can be sent -- and
doing it here is what lets a handler take and return plain message objects.

Every method served this way is unary. Volucer's reply path buffers one message and does not carry
a server-streaming body, so a request frame that declares more than one message is refused rather
than silently answered with the first.
"""

from __future__ import annotations

import struct

from .status import GrpcStatusException

#: One flag byte and a ``u32`` length.
HEADER_LEN = 5

_FLAG_COMPRESSED = 0x01
_U32 = struct.Struct(">I")


def unframe(body: bytes) -> bytes:
    """Unframe one request message.

    :raises GrpcStatusException: when the body is not exactly one uncompressed message.
    """
    if len(body) < HEADER_LEN:
        # An empty body is not an error: a method with no request fields is still sent as a
        # five-byte frame, but a client that sent nothing at all means "the default message",
        # which parses to an empty one.
        if not body:
            return b""

        raise GrpcStatusException.invalid_argument(
            "a gRPC request must be a framed message: "
            f"{len(body)} bytes is fewer than the {HEADER_LEN}-byte frame header"
        )

    if body[0] & _FLAG_COMPRESSED:
        # The server forwards the bytes untouched, so decompressing them here would mean the
        # adapter owning an encoding negotiation the application never took part in.
        raise GrpcStatusException.unimplemented(
            "this service received a compressed gRPC message, which it cannot decode"
        )

    declared, = _U32.unpack_from(body, 1)
    message = body[HEADER_LEN:]

    if len(message) != declared:
        raise GrpcStatusException.invalid_argument(
            f"a gRPC request frame declares {declared} message bytes but carries {len(message)}"
        )

    return bytes(message)


def frame(message: bytes) -> bytes:
    """Frame one reply message for the client.

    The compression flag is always zero: the adapter never compresses, and the server relays the
    bytes as given.
    """
    return b"\x00" + _U32.pack(len(message)) + message


__all__ = ["HEADER_LEN", "frame", "unframe"]
