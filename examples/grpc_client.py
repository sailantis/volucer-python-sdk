"""Call the example service, without a gRPC client library.

A gRPC call is an HTTP/1.1 POST with a framed body, so nothing here needs ``grpcio``: this writes
the frame, posts it, and reads the outcome out of the trailers where gRPC puts it. The point is to
show the wire rather than hide it -- the SDK's own tests use the same shape.

    python examples/serve_grpc.py      # in one terminal
    python examples/grpc_client.py     # in another, after starting the server
    python examples/grpc_client.py --bad      # a call that fails on purpose

Three things a reader should notice, because they are what people get wrong:

* **The HTTP status is 200 whatever happened.** The outcome is ``grpc-status``, in the trailer
  section. A client that checks the status line is checking a value that is always the same.
* **``http.client`` cannot read the outcome.** It discards the trailer section, so
  ``response.getheader("grpc-status")`` returns ``None`` for a reply that carries it -- which looks
  exactly like a server that sent no status at all. This uses a raw socket for that reason alone,
  and because reading the two sections separately is the point of the exercise.
* **A failed call has no body.** The five-byte frame is present and empty only on success; a failure
  carries ``grpc-message`` instead, and that sentence is not a message a protobuf parser can read.
"""

from __future__ import annotations

import argparse
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "gen"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from examples.grpc_pb2 import HelloReply, HelloRequest  # noqa: E402

from volucer_worker.grpc import frame, unframe  # noqa: E402

SERVICE = "greeter.v1.Greeter"


def call(
    host: str,
    port: int,
    method: str,
    message,
    metadata: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], dict[str, str], bytes]:
    """POST one framed message, returning ``(http_status, head, trailers, body)``."""
    body = frame(message.SerializeToString())

    headers = {
        "content-type": "application/grpc+proto",
        "te": "trailers",
        "connection": "close",
    }
    headers.update(metadata or {})

    request = [f"POST /{SERVICE}/{method} HTTP/1.1", f"Host: {host}:{port}"]
    request += [f"{name}: {value}" for name, value in headers.items()]
    request += [f"content-length: {len(body)}", "", ""]

    with socket.create_connection((host, port), timeout=10) as connection:
        connection.sendall("\r\n".join(request).encode("latin-1") + body)

        raw = b""
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            raw += chunk

    return _parse(raw)


def _parse(raw: bytes) -> tuple[int, dict[str, str], dict[str, str], bytes]:
    """Split a raw HTTP/1.1 response into status, head, trailers, and decoded body."""
    head, _, rest = raw.partition(b"\r\n\r\n")

    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1])
    received = _pairs(lines[1:])

    trailers: dict[str, str] = {}
    if received.get("transfer-encoding", "").lower() == "chunked":
        payload, trailer_lines = _dechunk(rest)
        trailers = _pairs(trailer_lines)
    else:
        payload = rest

    return status, received, trailers, payload


def _pairs(lines: list[str]) -> dict[str, str]:
    found: dict[str, str] = {}
    for line in lines:
        if ":" not in line:
            continue
        name, _, value = line.partition(":")
        found[name.strip().lower()] = value.strip()
    return found


def _dechunk(body: bytes) -> tuple[bytes, list[str]]:
    """Decode a chunked body, returning it and whatever lines followed the last chunk."""
    payload = b""
    position = 0

    while True:
        end_of_size = body.find(b"\r\n", position)
        if end_of_size == -1:
            return payload, []

        size = int(body[position:end_of_size].split(b";")[0] or b"0", 16)
        start = end_of_size + 2

        if size == 0:
            remainder = body[start:].decode("latin-1")
            return payload, [line for line in remainder.split("\r\n") if line]

        payload += body[start : start + size]
        position = start + size + 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--name", default="ada")
    parser.add_argument("--excitement", type=int, default=2)
    parser.add_argument(
        "--bad",
        action="store_true",
        help="call Refuse, which answers with PERMISSION_DENIED and no message",
    )
    parser.add_argument(
        "--missing",
        action="store_true",
        help="call a method that does not exist, which answers UNIMPLEMENTED",
    )
    arguments = parser.parse_args(argv)

    request = HelloRequest(name=arguments.name, excitement=arguments.excitement)
    method = "Refuse" if arguments.bad else "Missing" if arguments.missing else "SayHello"

    metadata = {"x-trace-id": "abc123", "x-tenant": "acme"}
    status, head, trailers, payload = call(
        arguments.host, arguments.port, method, request, metadata
    )

    grpc_status = trailers.get("grpc-status")
    if grpc_status is None:
        print(
            f"the reply carried no grpc-status, which is not success: HTTP {status}\n"
            f"  head      {head}\n  trailers  {trailers}"
        )
        return 1

    if grpc_status != "0":
        print(f"{method}: grpc-status {grpc_status} -- {trailers.get('grpc-message', '')}")
        return 0

    reply = HelloReply()
    reply.ParseFromString(unframe(payload))

    print(f"{method}: grpc-status 0")
    print(f"  message      {reply.message}")
    print(f"  served_at_ms {reply.served_at_ms}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
