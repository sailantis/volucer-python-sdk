"""A gRPC service, served from a volucer worker.

The whole path, end to end, with nothing invented::

    protoc --python_out=examples/gen --pyi_out=examples/gen examples/grpc.proto
    python examples/serve_grpc.py

The second line waits, because a worker speaks the volucer protocol rather than HTTP. Point a
``worker`` backend at this file -- the TOML is at the bottom of this docstring -- and a gRPC client
reaches it.

**What the SDK does and what the server does** is the thing worth seeing here. The server never
parses gRPC: it routes ``/package.Service/Method`` by path, hands the worker the framed message bytes
the client sent, and moves the worker's ``grpc-status`` and ``grpc-message`` headers into the trailer
section, where a gRPC client reads them. Everything between the framed bytes and your method is the
dispatcher's job, and everything below is what is left for an application: a method, a message type,
and nothing about the wire.

**Protobuf is optional for the SDK, not for this example.** ``google.protobuf`` provides the runtime
a ``protoc``-generated class needs. The SDK itself imports neither -- it only requires
``ParseFromString`` and ``SerializeToString`` on the classes a handler annotates -- so an
application that serves only HTTP installs no codec at all. A worker that serves *messages* needs
one, which is why ``protobuf`` is a dependency of this example and not of the package.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

# The generated modules live under `examples/gen`, and the package itself is one directory up --
# neither is on the path when this file is run as a script from another directory, which is exactly
# how the server starts it.
sys.path.insert(0, str(Path(__file__).resolve().parent / "gen"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    from examples.grpc_pb2 import HelloReply, HelloRequest
except ImportError:  # pragma: no cover - the message an operator needs, not a traceback
    sys.stderr.write(
        "The generated message classes are missing. Generate them first:\n\n"
        "    protoc --python_out=examples/gen --pyi_out=examples/gen examples/grpc.proto\n\n"
    )
    raise SystemExit(1)

from volucer_worker import Worker, grpc
from volucer_worker.grpc import Context

#: `greeter.v1` (the proto package) `.` `Greeter` (the proto service).
#:
#: This is the string the client puts in the path, and the string the backend must be allowed to
#: route -- all three have to agree, and they are one value written three times.
SERVICE = "greeter.v1.Greeter"


class GreeterService:
    """A handler is an ordinary class.

    It implements no interface, and that is deliberate: a ``grpc_tools`` stub's server base class
    brings its own server and context types with it, so no SDK could satisfy it. The dispatcher
    matches on the *shape* of a method instead -- ``(ctx, request) -> reply`` with message classes in
    the annotations -- which is why this class needs no import from the SDK at all beyond ``Context``.
    """

    def SayHello(self, ctx: Context, request: HelloRequest) -> HelloReply:
        """The one RPC.

        Everything about the wire is already done by the time this runs: the frame is stripped, the
        request message is parsed, and the reply it returns is serialised, framed and put in the
        response body. ``ctx`` is where the call's metadata lives -- the client's headers, minus the
        HTTP envelope -- and it is also how a handler sees the peer address, cookies and TLS state,
        none of which a worker has a SAPI for.
        """
        # A status a client reads. Raising is how a handler chooses one; any other exception becomes
        # INTERNAL and is logged rather than sent, so the two are deliberately different ways of
        # saying "this failed".
        if request.name == "":
            raise grpc.GrpcStatusException.invalid_argument("name must not be empty")

        # Metadata is the client's own headers. A real service would use it for a trace id, a tenant,
        # or an authorization token; here it is echoed back so you can see it survive the hop.
        trace = ctx.metadata_value("x-trace-id") or "none"
        tenant = ctx.metadata_value("x-tenant") or "none"

        return HelloReply(
            message=(
                f"Hello {request.name}{'!' * max(1, request.excitement)} "
                f"(trace={trace} tenant={tenant} peer={ctx.peer_address})"
            ),
            served_at_ms=int(time.time() * 1000),
        )

    def Refuse(self, ctx: Context, request: HelloRequest) -> HelloReply:
        """A method that answers with a status instead of a message.

        Kept separate from :meth:`SayHello` because the two are different outcomes on the wire: this
        one has ``grpc-status: 7`` in the trailers and no message body, and it is worth seeing that a
        failed call still arrives as HTTP 200. gRPC reports every outcome in the trailer section, so
        a 500 here would be a status the client cannot read.
        """
        raise grpc.GrpcStatusException.permission_denied(
            f"this example refuses everyone: {request.name}"
        )


# ---------------------------------------------------------------------------
# The dispatcher's two seams
#
#  - the resolver, which turns a class into an object. Here it is the constructor; a framework
#    integration passes its container, so a handler is injected exactly like a view.
#  - the reporter, where an unexpected failure goes. Here it is stderr; an integration passes its
#    logger. A gRPC client reads only a status code, so without this a failure would leave no trace
#    anywhere at all.
#
# Handlers are resolved once, at registration, not per call.
# ---------------------------------------------------------------------------
dispatcher = grpc.ServiceDispatcher(
    resolver=lambda handler_class: handler_class(),
    report=lambda message, error: sys.stderr.write(f"[grpc] {message}\n"),
)

dispatcher.service(SERVICE, GreeterService)


# ---------------------------------------------------------------------------
# Serve
#
# ``on_grpc`` registers the handler and ``run`` starts the loop, which is the shape a worker needs
# when it also serves HTTP. ``run_grpc`` is the same thing for a worker that serves *only* calls -- it
# registers the handler and serves with a 404 for any HTTP request that reaches it, because a process
# that exists to answer calls should say so rather than inventing routes.
#
# Registering the handler is all it takes: a call is identified by its content type, so one process
# serves both protocols and this only decides who answers a call.
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    Worker.connect().run_grpc(dispatcher)

# The backend configuration, so this file is self-contained. Save it and point the server at it::
#
#     [server]
#     http = "0.0.0.0:8001"
#
#     [backends.grpc]
#     kind = "worker"
#     command = "python /absolute/path/to/examples/serve_grpc.py"
#     workers = 2
#
#     # Tell the server which services this backend may serve. Without one of these three keys the
#     # call is refused before a worker is involved, and the refusal names the missing key.
#     grpc_services = ["greeter.v1.Greeter"]
#
#     # Or, instead of listing names, let the server read them from the proto:
#     # grpc_proto = ["examples/grpc.proto"]
#     # grpc_serve_any = true
#
# Then call it. Any gRPC client works, and `curl` speaks enough of it without HTTP/2 support: volucer
# serves gRPC over HTTP/1.1 as well, which is what makes this check possible on a machine with no
# `grpcio` installed. Write a framed `HelloRequest{name:"ada", excitement:2}` -- five prefix bytes,
# then the message -- and post it with the two headers gRPC requires::
#
#     printf '\x00\x00\x00\x00\x07\x0a\x03ada\x10\x02' > request.bin
#     curl -sS -X POST \
#          -H 'content-type: application/grpc+proto' \
#          -H 'te: trailers' \
#          -H 'x-trace-id: abc123' -H 'x-tenant: acme' \
#          --data-binary @request.bin -D - -o reply.bin \
#          http://127.0.0.1:8001/greeter.v1.Greeter/SayHello
#
# The head says `HTTP/1.1 200 OK`, `trailer: grpc-status, grpc-message` and `grpc-status: 0`;
# `reply.bin` is one framed message. Ask for a method that does not exist and the same 200 comes back
# with `grpc-status: 12` and the reason in `grpc-message`, which is the whole point of gRPC putting
# the outcome in the trailers: the status is the same whatever happened.
#
# `examples/grpc_client.py` does all of this in Python and decodes the reply, which is easier to read
# than a hex dump.
