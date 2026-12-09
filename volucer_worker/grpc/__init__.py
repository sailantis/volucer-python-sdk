"""The gRPC half of the worker protocol: statuses, framing, dispatch and registration.

Volucer never parses a gRPC message. A call arrives as an ordinary ``REQUEST`` whose content type is
``application/grpc...`` and whose body is length-delimited framed protobuf; the server routes it by
path, hands the worker the framed bytes, and moves the worker's ``grpc-status`` header into the
response trailers a client reads. That means the schema belongs to the application, and this package
is only the transport: it unframes, parses, frames and maps failures to statuses.

The ordinary use passes the dispatcher to a worker::

    from volucer_worker import Worker, grpc

    rpc = grpc.ServiceDispatcher(build_handler)
    rpc.service("greeter.v1.Greeter", GreeterService)

    Worker.connect().run_grpc(rpc)

Or wire it by hand with ``Worker.on_grpc``::

    Worker.connect().on_grpc(lambda request, worker: rpc.handle(request))

Nothing here needs ``protobuf`` to be installed. A message class is detected by its shape --
buildable with no arguments, and round-tripping through ``ParseFromString`` and
``SerializeToString`` -- so an application without a protobuf runtime has no RPC methods to register
rather than an import error.
"""

from __future__ import annotations

from . import status
from .context import Context
from .dispatcher import Reporter, ServiceDispatcher
from .framer import HEADER_LEN, frame, unframe
from .method import ServiceMethod, serialize
from .registry import FILE, from_callable, load
from .response import GrpcResponse
from .status import (
    ABORTED,
    ALREADY_EXISTS,
    CANCELLED,
    DATA_LOSS,
    DEADLINE_EXCEEDED,
    FAILED_PRECONDITION,
    INTERNAL,
    INVALID_ARGUMENT,
    NAMES,
    NOT_FOUND,
    OK,
    OUT_OF_RANGE,
    PERMISSION_DENIED,
    RESOURCE_EXHAUSTED,
    UNAUTHENTICATED,
    UNAVAILABLE,
    UNIMPLEMENTED,
    UNKNOWN,
    GrpcStatusException,
)

# The status codes are re-exported flat as well as under `status`, because a handler writes
# `grpc.GrpcResponse.fail(grpc.NOT_FOUND, ...)` far more often than it spells `grpc.status.`.

__all__ = [
    "ABORTED",
    "ALREADY_EXISTS",
    "CANCELLED",
    "DATA_LOSS",
    "DEADLINE_EXCEEDED",
    "FAILED_PRECONDITION",
    "FILE",
    "HEADER_LEN",
    "INTERNAL",
    "INVALID_ARGUMENT",
    "NAMES",
    "NOT_FOUND",
    "OK",
    "OUT_OF_RANGE",
    "PERMISSION_DENIED",
    "RESOURCE_EXHAUSTED",
    "UNAUTHENTICATED",
    "UNAVAILABLE",
    "UNIMPLEMENTED",
    "UNKNOWN",
    "Context",
    "GrpcResponse",
    "GrpcStatusException",
    "Reporter",
    "ServiceDispatcher",
    "ServiceMethod",
    "frame",
    "from_callable",
    "load",
    "serialize",
    "status",
    "unframe",
]
