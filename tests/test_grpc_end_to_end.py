"""End-to-end gRPC: the real server, a real ``protoc`` message, and the real wire.

The rest of the gRPC suite tests this SDK against its own model of a call. This file is the one that
proves the model is right, because the other end is the Rust server and the bytes are a message
``protoc`` generated.

It is skipped unless a built ``volucer`` binary can be found, the same convention
:mod:`tests.test_end_to_end` uses -- and ``VOLUCER_E2E=1`` makes a skip a failure in CI.

What each assertion is for:

* a call reaches this worker and its reply decodes -- the path from content type to handler works;
* ``grpc-status`` is ``0`` and travels in a *header*, not the status line, because the server moves
  it into the trailers -- the one place the worker protocol bends a header into something else;
* a method the application does not implement answers ``UNIMPLEMENTED`` with the same HTTP 200,
  which is a normal answer rather than a transport failure;
* a status a handler raises arrives with its code and its message, and with no body;
* a page request still reaches the HTTP handler in the same process, which is the whole reason a
  call is identified by media type instead of by backend.
"""

from __future__ import annotations

import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from .test_end_to_end import e2e_required, free_port, http_get, should_run, volucer_binary

SDK_ROOT = Path(__file__).resolve().parents[1]
WORKER = SDK_ROOT / "examples" / "serve_grpc.py"
GEN = SDK_ROOT / "examples" / "gen"

#: `protoc` is what generates the message classes, so an example that never ran it has no messages.
HAVE_GENERATED = (GEN / "examples" / "grpc_pb2.py").is_file()

if HAVE_GENERATED:
    sys.path.insert(0, str(GEN))

    from examples.grpc_pb2 import HelloReply, HelloRequest

    from volucer_worker.grpc import frame, unframe

SERVICE = "greeter.v1.Greeter"


def grpc_call(
    port: int, method: str, message, metadata: dict[str, str] | None = None
) -> tuple[int, dict[str, str], dict[str, str], bytes]:
    """POST one framed message, returning ``(http_status, head, trailers, body)``.

    **A raw socket, deliberately.** gRPC's outcome travels in the HTTP *trailer section*, and
    ``http.client`` discards trailers -- so a test using it would assert the absence of the very
    thing it is meant to check, and would pass no matter what status the worker sent.

    The two sections are returned separately rather than merged, because that is the property worth
    asserting: a reply whose status arrived in the *head* would satisfy a merged lookup just as well,
    and a header-only reply is exactly the regression this test exists to catch.
    """
    body = frame(message.SerializeToString())

    headers = {
        "content-type": "application/grpc+proto",
        "te": "trailers",
        "connection": "close",
    }
    headers.update(metadata or {})

    request = [f"POST /{SERVICE}/{method} HTTP/1.1", f"Host: 127.0.0.1:{port}"]
    request += [f"{name}: {value}" for name, value in headers.items()]
    request += [f"content-length: {len(body)}", "", ""]

    with socket.create_connection(("127.0.0.1", port), timeout=30) as connection:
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

    received = _header_pairs(lines[1:])
    trailers: dict[str, str] = {}

    if received.get("transfer-encoding", "").lower() == "chunked":
        payload, trailer_lines = _dechunk(rest)
        trailers = _header_pairs(trailer_lines)
    else:
        payload = rest

    return status, received, trailers, payload


def _header_pairs(lines: list[str]) -> dict[str, str]:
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


@unittest.skipUnless(
    should_run(volucer_binary() is not None and HAVE_GENERATED, e2e_required()),
    "no volucer binary or no generated messages: set VOLUCER_BIN and run protoc",
)
class GrpcEndToEndTest(unittest.TestCase):
    server: subprocess.Popen | None = None
    port = 0
    root: tempfile.TemporaryDirectory | None = None

    @classmethod
    def setUpClass(cls) -> None:
        binary = volucer_binary()
        if binary is None:
            raise AssertionError("VOLUCER_E2E=1 but no volucer binary was found; set VOLUCER_BIN")

        cls.root = tempfile.TemporaryDirectory(prefix="volucer-py-grpc-")
        root = Path(cls.root.name)
        (root / "app.py").write_text("# served by the worker\n", encoding="utf-8")
        cls.port = free_port()

        command = f"{sys.executable} {WORKER.as_posix()}"
        if "'" in command:
            raise AssertionError("the interpreter path contains a single quote")

        config = root / "volucer.toml"
        config.write_text(
            "\n".join(
                [
                    "[server]",
                    'default_backend = "grpc"',
                    f'http = "127.0.0.1:{cls.port}"',
                    f'document_root = "{root.as_posix()}"',
                    'front_controller = "app.py"',
                    'script_extensions = ["py"]',
                    "",
                    "[backends.grpc]",
                    'kind = "worker"',
                    f"command = '{command}'",
                    "workers = 1",
                    "max_requests = 0",
                    # Without one of the three keys the server refuses the call before a worker is
                    # involved, and the refusal names the missing key -- which is what this asserts
                    # is configured rather than assumed.
                    f'grpc_services = ["{SERVICE}"]',
                ]
            ),
            encoding="utf-8",
        )

        cls.server = subprocess.Popen(
            [binary, "serve", "--config", str(config)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                http_get(cls.port, "/health")
                return
            except OSError:
                if cls.server.poll() is not None:
                    out, err = cls.server.communicate(timeout=5)
                    raise AssertionError(
                        "the server exited before answering:\n"
                        + out.decode(errors="replace")
                        + err.decode(errors="replace")
                    )
                time.sleep(0.05)

        cls.server.kill()
        out, err = cls.server.communicate(timeout=10)
        raise AssertionError(
            "the server never answered within 30s\n"
            f"--- config ---\n{config.read_text(encoding='utf-8')}\n"
            f"--- stdout ---\n{out.decode(errors='replace')}\n"
            f"--- stderr ---\n{err.decode(errors='replace')}"
        )

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.server is not None:
            cls.server.terminate()
            try:
                cls.server.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                cls.server.kill()
                cls.server.communicate(timeout=5)
        if cls.root is not None:
            cls.root.cleanup()

    def test_a_call_answers_with_a_decodable_message(self) -> None:
        status, head, trailers, body = grpc_call(
            self.port,
            "SayHello",
            HelloRequest(name="ada", excitement=2),
            {"x-trace-id": "abc123", "x-tenant": "acme"},
        )

        self.assertEqual(200, status, "a gRPC reply is always HTTP 200")
        self.assertEqual("0", trailers.get("grpc-status"), trailers)
        self.assertNotIn("grpc-message", trailers, "a successful call has no reason")

        reply = HelloReply()
        reply.ParseFromString(unframe(body))

        self.assertIn("Hello ada!!", reply.message)
        self.assertIn("trace=abc123", reply.message, "metadata survives the hop")
        self.assertIn("tenant=acme", reply.message)
        self.assertGreater(reply.served_at_ms, 0)

    def test_the_status_arrives_in_the_trailer_section_not_the_head(self) -> None:
        """gRPC reports every outcome in the trailers, and volucer moves the header there.

        Asserted as a property of the reply rather than a detail of the parser: a reply whose
        ``grpc-status`` came back in the head would read identically through a merged lookup, and a
        header-only reply is exactly the regression worth catching.
        """
        status, head, trailers, _ = grpc_call(self.port, "SayHello", HelloRequest(name="ada"))

        self.assertEqual(200, status)
        self.assertNotIn("grpc-status", head, "the outcome is not an ordinary header")
        self.assertIn("grpc-status", trailers, "it is a trailer, which is where a client reads it")
        self.assertIn(
            "grpc-status",
            head.get("trailer", ""),
            "and the head announces the trailer section it will send",
        )

    def test_an_empty_request_field_gets_the_status_the_handler_raised(self) -> None:
        status, head, trailers, body = grpc_call(self.port, "SayHello", HelloRequest(name=""))

        self.assertEqual(200, status, "a failure is still a 200: the outcome is in the trailers")
        self.assertEqual("3", trailers.get("grpc-status"), trailers)
        self.assertEqual("name must not be empty", trailers.get("grpc-message"))
        self.assertEqual(b"", body, "a failed call carries no message")

    def test_a_refusal_keeps_its_own_status(self) -> None:
        status, head, trailers, _ = grpc_call(self.port, "Refuse", HelloRequest(name="bob"))

        self.assertEqual(200, status)
        self.assertEqual("7", trailers.get("grpc-status"))
        self.assertIn("refuses everyone: bob", trailers.get("grpc-message") or "")

    def test_an_unimplemented_method_is_a_normal_answer(self) -> None:
        status, head, trailers, _ = grpc_call(self.port, "NoSuchMethod", HelloRequest(name="ada"))

        self.assertEqual(200, status)
        self.assertEqual("12", trailers.get("grpc-status"))
        self.assertIn("NoSuchMethod", trailers.get("grpc-message") or "")

    def test_a_page_request_still_reaches_the_worker(self) -> None:
        """One process, both protocols: the call is routed by media type, not by backend."""
        status, _, _ = http_get(self.port, "/some-page")

        # `run_grpc` serves a 404 for a page, by name, rather than pretending to have routes.
        self.assertEqual(404, status)
