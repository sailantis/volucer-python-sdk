"""End-to-end: the real server, the real Python worker, the real protocol.

Everything else in this suite tests this SDK against its own model of the protocol. This
test is the one that proves the model is right, because the other end is the Rust server
rather than a fixture.

It is skipped unless ``VOLUCER_BIN`` names a built ``volucer`` binary — the same convention
`sailantis/volucer` uses for its own end-to-end suites, which set ``VOLUCER_E2E=1`` so a
skip is a failure in CI.

What has to hold, and each is a way a worker can be wrong without noticing:

* a request is routed to this process and the answer comes back;
* the response body survives the chunking, including a body larger than one frame;
* two consecutive requests do not see each other's state — the check that a worker is
  really *reset* rather than merely reused;
* application output does not corrupt the framing, because this SDK rebinds stdout;
* the server accepts the `HELLO_ACK` this SDK sends, including `runtime`.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

# The package itself, for the tests that need no binary: importing it is safe on every
# platform — `supervisor` only refuses when `serve()` is called, not when it is imported.
from volucer_worker import Worker, protocol, supervisor

SDK_ROOT = Path(__file__).resolve().parents[1]
WORKER = SDK_ROOT / "examples" / "wsgi_app.py"


def volucer_binary() -> str | None:
    explicit = os.environ.get("VOLUCER_BIN")
    if explicit and Path(explicit).is_file():
        return explicit
    # The sibling checkout, which is where this SDK is developed; CI checks the server out
    # into `volucer/` inside this repository, which the second candidate covers.
    for candidate in (
        SDK_ROOT.parent / "volucer" / "target" / "debug",
        SDK_ROOT / "volucer" / "target" / "debug",
    ):
        binary = candidate / ("volucer.exe" if sys.platform == "win32" else "volucer")
        if binary.is_file():
            return str(binary)
    return None


def e2e_required() -> bool:
    """Whether a skip must be a failure.

    ``VOLUCER_E2E=1`` is what CI sets, for the reason the server's own suites use it: a
    skipped end-to-end test and a passing one are the same green.
    """
    return os.environ.get("VOLUCER_E2E") == "1"


def should_run(has_binary: bool, required: bool) -> bool:
    """Whether the end-to-end suite runs rather than skips.

    A named function rather than an expression inside the decorator, because the expression
    was written backwards once (``has_binary or not required``) and a decorator argument
    cannot be tested. Only the case of *neither* a binary nor a requirement skips.
    """
    return has_binary or required


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def http_get(port: int, path: str) -> tuple[int, dict[str, str], bytes]:
    with socket.create_connection(("127.0.0.1", port), timeout=30) as connection:
        request = (
            f"GET {path} HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n"
        )
        connection.sendall(request.encode())
        raw = b""
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            raw += chunk

    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1])
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
    return status, headers, body


@unittest.skipUnless(
    should_run(volucer_binary() is not None, e2e_required()),
    "no volucer binary: set VOLUCER_BIN or build the server checkout",
)
class EndToEndTest(unittest.TestCase):
    server: subprocess.Popen | None = None
    port = 0
    root: tempfile.TemporaryDirectory | None = None

    @classmethod
    def setUpClass(cls) -> None:
        binary = volucer_binary()
        if binary is None:
            raise AssertionError(
                "VOLUCER_E2E=1 but no volucer binary was found; set VOLUCER_BIN"
            )
        cls.root = tempfile.TemporaryDirectory(prefix="volucer-py-e2e-")
        root = Path(cls.root.name)
        # The document root has to exist and the entry point has to be routable, so the
        # server's own `script_extensions` has to name `py` — which is step 38 of the plan,
        # and this test is also its proof.
        (root / "app.py").write_text("# served by the worker\n", encoding="utf-8")
        cls.port = free_port()

        config = root / "volucer.toml"
        # The command is written as a TOML *literal* string, because a Windows path in a
        # basic string turns `\U` into a unicode escape. The one thing a literal string
        # cannot carry is a single quote, so a command containing one is rejected here
        # rather than producing a confusing parse error.
        command = f"{sys.executable} {WORKER.as_posix()}"
        self_check = "'" not in command
        if not self_check:
            raise AssertionError("the interpreter path contains a single quote")
        config.write_text(
            "\n".join(
                [
                    "[server]",
                    'default_backend = "py"',
                    f'http = "127.0.0.1:{cls.port}"',
                    f'document_root = "{root.as_posix()}"',
                    'front_controller = "app.py"',
                    'script_extensions = ["py"]',
                    "",
                    "[backends.py]",
                    'kind = "worker"',
                    f"command = '{command}'",
                    "workers = 1",
                    "max_requests = 0",
                ]
            ),
            encoding="utf-8",
        )

        cls.server = subprocess.Popen(
            [binary, "serve", "--config", str(config)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        # Wait for the listener to answer rather than sleeping a guessed amount: a port that
        # is bound is the only readiness signal this test can observe.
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
        # The timeout used to say only "never answered", which is the least useful version of
        # this failure: a server that is running and serving nothing looks identical to one
        # that is misconfigured, and the only evidence was its stderr, which was discarded.
        # The config is printed too, because the config is what the test writes.
        cls.server.kill()
        out, err = cls.server.communicate(timeout=10)
        raise AssertionError(
            "the server never answered within 30s\n"
            f"--- command ---\n{binary} serve --config {config}\n"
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

    def test_a_request_reaches_the_python_worker(self) -> None:
        status, headers, body = http_get(self.port, "/items?id=7")
        self.assertEqual(200, status, body)
        self.assertEqual("application/json", headers.get("content-type"))
        payload = json.loads(body)
        self.assertEqual("/items", payload["path"])
        self.assertEqual("id=7", payload["query"])
        self.assertEqual("http", payload["scheme"])
        self.assertEqual("example.test", payload["host"])

    def test_two_requests_do_not_see_each_others_state(self) -> None:
        # The acceptance criterion for a worker bridge, and the reason a request handler is
        # expected to reset: the first request's query must not appear in the second's.
        _, _, first = http_get(self.port, "/first?marker=one")
        _, _, second = http_get(self.port, "/second")
        self.assertEqual("marker=one", json.loads(first)["query"])
        self.assertEqual(
            "",
            json.loads(second)["query"],
            "the second request must not inherit the first one's query string",
        )
        self.assertEqual("/second", json.loads(second)["path"])


ATTACH_SUPERVISOR = '''\
"""An `attach` supervisor for the platforms without `fork`, using a thread.

The SDK's real supervisor is :mod:`volucer_worker.supervisor`, covered by
`SupervisorEndToEndTest`. This fixture exists so the *contract* — serving a connection
somebody else opened — is proven on Windows too, where `os.fork()` does not exist.

volucer only dials the relay in this mode and creates no process at all, because the side
that owns the listening socket has to be the side that owns the fork.
"""

import os
import socket
import sys
import threading

sys.path.insert(0, {sdk!r})

from volucer_worker import Response, Worker  # noqa: E402

port = int(sys.argv[1])
log = sys.argv[2]


def note(line):
    with open(log, "a", encoding="utf-8") as handle:
        handle.write(line + "\\n")


def serve(connection):
    try:
        # `makefile`, because the worker reads and writes *file-like* streams and a socket is
        # not one: `read` and `write` are what the SDK calls. This is the one Python-specific
        # line a supervisor needs, and copying the PHP example without it fails with
        # `AttributeError: 'socket' object has no attribute 'read'`.
        Worker.create(
            connection.makefile("rb", buffering=0),
            connection.makefile("wb", buffering=0),
        ).run(lambda request, worker: Response.text("attach " + request.uri + "\\n"))
        note("clean")
    except BaseException as error:  # noqa: BLE001 - the point is to report anything
        note("raised " + type(error).__name__ + ": " + str(error))
    finally:
        connection.close()


listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", port))
listener.listen(64)
note("ready")

while True:
    connection, _ = listener.accept()
    note("accepted")
    # A thread, not a fork: this fixture exists for the platforms that have no `fork`, so it
    # must work there. The fork itself is covered by the SDK's own supervisor, below.
    threading.Thread(target=serve, args=(connection,), daemon=True).start()
'''

#: A supervisor that drives the SDK's own `supervisor.serve`, with a handler that reports
#: the child that served. Run in a subprocess so the fork does not inherit the test runner.
SDK_SUPERVISOR = '''\
"""Drive `volucer_worker.supervisor.serve` with a handler that names its child."""

import os
import sys

sys.path.insert(0, {sdk!r})

from volucer_worker import Response, supervisor  # noqa: E402

relay = sys.argv[1]
log = sys.argv[2]


def note(line):
    # Appended with `open(..., "a")` rather than written through a buffered stream: a forked
    # child would otherwise re-emit whatever the master had buffered.
    with open(log, "a", encoding="utf-8") as handle:
        handle.write(line + "\\n")


def handler(request, worker):
    return Response.text("attach " + request.uri + " pid=" + str(os.getpid()) + "\\n")


if __name__ == "__main__":
    note("ready")
    supervisor.serve(relay, handler, children=2)
'''

#: A master that reports the boot it stamped, and notes when it drains.
#:
#: Started either by volucer (`command`, which exports `VOLUCER_RELAY_SOCKET`) or directly by a
#: test (which passes the relay as an argument), so the same fixture proves both halves: that a
#: successor's `rename` publishes the path, and that the predecessor notices and drains with no
#: signal at all.
#:
#: The boot id is logged because it is otherwise invisible: a `HELLO_ACK` only ever reports the
#: boot of whichever master the relay last led to, so a hand-over cannot be observed from a
#: handshake
#: alone. The handler reports it in the body as well, which is what makes "a *different* master
#: answered" assertable from outside the process.
HANDOVER_SUPERVISOR = '''\
"""An `attach` master: log the boot id, serve, and drain when a successor takes the relay."""

import os
import sys
import threading
import time

sys.path.insert(0, {sdk!r})

from volucer_worker import Response, supervisor  # noqa: E402

log = sys.argv[1]
# Absent when volucer started this process: the address then arrives in `VOLUCER_RELAY_SOCKET`,
# which is the form a deployment uses — one copy of the address instead of two that can drift.
relay = sys.argv[2] if len(sys.argv) > 2 else None


def note(line):
    # Appended, never buffered: a forked child would otherwise re-emit whatever the master had
    # buffered, and the pid is part of every line because two masters write to this one file.
    with open(log, "a", encoding="utf-8") as handle:
        handle.write(str(os.getpid()) + " " + line + "\\n")


def handler(request, worker):
    # The child reports the stamp it inherited, which is the master's — read from the module the
    # master stamped before the fork. So the body itself says which master answered.
    return Response.text(
        "boot=" + str(supervisor.boot_id()) + " pid=" + str(os.getpid()) + " uri=" + request.uri
    )


def watch():
    while supervisor.boot_id() == 0:
        time.sleep(0.01)
    note("boot " + str(supervisor.boot_id()))


if __name__ == "__main__":
    note("started " + str(os.getpid()))
    threading.Thread(target=watch, daemon=True).start()
    try:
        supervisor.serve(relay, handler, children=2)
    finally:
        note("drained")
'''


def master_boots(log: Path) -> list[int]:
    """Every `boot` line in a masters' log, in the order the masters stamped them."""
    boots = []
    for line in log.read_text(encoding="utf-8").splitlines():
        if " boot " in line:
            boots.append(int(line.rsplit(" ", 1)[1]))
    return boots


def body_field(body: bytes, name: str) -> str:
    """One `name=value` field out of a handler's plain-text body."""
    for part in body.decode(errors="replace").split():
        key, _, value = part.partition("=")
        if key == name:
            return value
    raise AssertionError(f"no {name!r} in {body!r}")


@unittest.skipUnless(
    hasattr(os, "fork") and hasattr(socket, "AF_UNIX"),
    "the hand-over needs os.fork() and AF_UNIX",
)
class MasterHandoverTest(unittest.TestCase):
    """Two masters, one relay path, no server and no signals — the SDK's half of a hand-over.

    Deliberately server-free, so it runs anywhere with `fork` and `AF_UNIX`. What it proves is
    exactly the part the SDK owns, and every clause of it is a defect that was found in a real
    deployment:

    * the path is never absent, because the socket is bound under a temporary name and `rename`d
      onto it — so a dial between the two never fails with "no such file";
    * the predecessor *notices* the takeover at its next accept-loop wake and drains itself,
      with nobody sending it a signal;
    * the predecessor leaves the path alone on exit, because the path is the successor's now.

    The failure these guard against is silent: a hand-over that looks complete, with a relay
    nobody is listening on behind it.
    """

    def setUp(self) -> None:
        self.root = tempfile.TemporaryDirectory(prefix="volucer-handover-")
        self.dir = Path(self.root.name)
        self.log = self.dir / "masters.log"
        self.relay_path = self.dir / "relay.sock"
        self.relay = "unix:" + self.relay_path.as_posix()
        self.script = self.dir / "master.py"
        self.script.write_text(HANDOVER_SUPERVISOR.format(sdk=str(SDK_ROOT)), encoding="utf-8")
        self.processes: list[subprocess.Popen] = []

    def tearDown(self) -> None:
        for process in self.processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)
        self.root.cleanup()

    def start(self) -> subprocess.Popen:
        process = subprocess.Popen(
            [sys.executable, str(self.script), str(self.log), self.relay],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.processes.append(process)
        return process

    def wait_for(self, needle: str, process: subprocess.Popen | None = None) -> None:
        deadline = time.time() + 20
        while time.time() < deadline:
            if self.log.is_file() and needle in self.log.read_text(encoding="utf-8"):
                return
            if process is not None and process.poll() is not None:
                _, err = process.communicate(timeout=5)
                raise AssertionError(
                    f"a master exited before saying {needle!r}:\n{err.decode(errors='replace')}"
                )
            time.sleep(0.02)
        raise AssertionError(
            f"no master ever said {needle!r}:\n"
            + (self.log.read_text(encoding="utf-8") if self.log.is_file() else "<no log>")
        )

    def exchange(self, path: str = "/probe") -> bytes:
        """One request over the relay path, as the server would send it."""
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(10)
            connection.connect(str(self.relay_path))
            frames = _hello_and_request(path)
            connection.sendall(frames)
            return _read_body(connection)

    def test_a_successor_takes_the_relay_and_the_predecessor_drains_by_itself(self) -> None:
        predecessor = self.start()
        self.wait_for(" boot ")

        first = self.exchange("/before")
        predecessor_boot = int(body_field(first, "boot"))
        self.assertGreater(predecessor_boot, 0, "a master stamps a real boot time")
        self.assertTrue(self.relay_path.exists())

        # --- the hand-over, with no signal and no server involved ---
        successor = self.start()
        deadline = time.time() + 20
        while time.time() < deadline and len(master_boots(self.log)) < 2:
            time.sleep(0.02)
        self.assertEqual(2, len(master_boots(self.log)), "both masters stamped a boot")

        # The predecessor drained on its own, which is the accept loop noticing the path no
        # longer leads to it. Nothing signalled it: this test sends no signal at all.
        predecessor.wait(timeout=20)
        self.assertEqual(
            0,
            predecessor.returncode,
            "the predecessor exited cleanly:\n"
            + predecessor.stderr.read().decode(errors="replace"),
        )

        successor_boot = max(master_boots(self.log))
        self.assertGreater(successor_boot, predecessor_boot, "the successor's boot is newer")

        # And the relay leads to the successor: the drained predecessor did not unlink a path
        # that is no longer its own.
        self.assertTrue(
            self.relay_path.exists(), "the predecessor left the successor's socket alone"
        )
        after = self.exchange("/after")
        self.assertEqual(str(successor_boot), body_field(after, "boot"))
        self.assertNotEqual(
            body_field(first, "pid"),
            body_field(after, "pid"),
            "a different master's child answered, which is what a deploy has to change",
        )

        successor.kill()
        successor.wait(timeout=10)

    def test_sigusr2_drains_the_master_without_a_successor(self) -> None:
        """`SIGUSR2` is what a service manager sends after a successor is already listening.

        Asserted separately from the takeover because it is a different mechanism reaching the
        same decision: the predecessor must stop accepting and exit, and it must still remove
        its own path, since nobody took it over. A master that ignored the signal would leave
        two of them, and one that treated it as "somebody else owns the path"
        would leave a relay behind with nobody listening on it.
        """
        master = self.start()
        self.wait_for(" boot ")
        self.exchange("/alive")
        self.assertTrue(self.relay_path.exists())

        master.send_signal(signal.SIGUSR2)
        master.wait(timeout=20)
        self.assertEqual(
            0,
            master.returncode,
            "a signalled drain is a clean exit:\n"
            + master.stderr.read().decode(errors="replace"),
        )
        self.assertIn("drained", self.log.read_text(encoding="utf-8"))
        self.assertFalse(
            self.relay_path.exists(),
            "with no successor, the master still owns the path and still removes it",
        )

    def test_sighup_is_answered_with_guidance_rather_than_ignored(self) -> None:
        """`SIGHUP` belongs to volucer, not to a master, and saying so is the useful answer.

        The default disposition for `SIGHUP` is *terminate*, so a master that left it alone
        would die on a signal aimed at the server — and a master that silenced it would leave
        an operator believing the application had reloaded. Both are worse than one line on
        stderr.
        """
        master = self.start()
        self.wait_for(" boot ")

        master.send_signal(signal.SIGHUP)
        time.sleep(0.3)
        self.assertIsNone(master.poll(), "SIGHUP did not kill the master")

        # And the advice names the signal that does work on a master.
        master.send_signal(signal.SIGUSR2)
        master.wait(timeout=20)
        err = master.stderr.read().decode(errors="replace")
        self.assertIn("SIGHUP ignored", err)
        self.assertIn("USR2", err)


def _hello_and_request(uri: str) -> bytes:
    """The frames a server sends: HELLO, then one REQUEST with no body."""
    hello = protocol.json_bytes({"protocol_version": 1})
    request = protocol.json_bytes(
        {
            "method": "GET",
            "uri": uri,
            "protocol": "HTTP/1.1",
            "headers": [["host", "example.test"]],
            "remote_addr": "127.0.0.1",
            "body_len": 0,
            "script_filename": "/srv/app.py",
            "https": False,
        }
    )
    return protocol.Frame(protocol.HELLO, 0, hello).encode() + protocol.Frame(
        protocol.REQUEST, 1, request
    ).encode()


def _read_body(connection: socket.socket) -> bytes:
    """Read frames until END, returning the RESPONSE body.

    The reading half of :class:`Worker` is reused rather than reimplemented: it already skips
    `LOG`, `METRIC` and `EVENT` — frames an application may emit at any time and which carry no
    request id, so a hand-written reader that treated one as the response would fail only when
    the application happened to log.
    """
    worker = Worker.create(
        connection.makefile("rb", buffering=0),
        connection.makefile("wb", buffering=0),
    )
    body = b""
    while True:
        header = worker.read_header()
        if header is None:
            raise AssertionError("the master closed the connection before answering")
        payload = worker.read_payload(header)
        if header.message_type == protocol.RESPONSE:
            body = b""
        elif header.message_type == protocol.BODY and header.request_id == 1:
            body += payload
        elif header.message_type == protocol.END:
            return body
        elif header.message_type == protocol.ERROR:
            raise AssertionError(f"the worker reported an error: {payload!r}")


@unittest.skipUnless(
    should_run(volucer_binary() is not None, e2e_required()) and hasattr(os, "fork"),
    "the hand-over needs os.fork() and a real server; set VOLUCER_BIN and run on Unix",
)
class HandoverEndToEndTest(unittest.TestCase):
    """`volucer workers restart` deploys an `attach` pool by handing it to a successor master.

    This is the deployment the mechanism exists for, and it is the one figure `boot_id` was
    added for: an `attach` worker is a *copy* of its master, so restarting children runs the
    same code.
    Only a new master runs new code, and only `boot_id` can prove that one did.

    The successor is started by volucer (through `command`), not by this test, so the whole path
    is covered: volucer spawns the master, the SDK publishes the relay, volucer re-dials the
    slots, and the sweep compares the reported `boot_id`s to decide whether it rolled.
    """

    server: subprocess.Popen | None = None
    port = 0
    status = 0
    root: tempfile.TemporaryDirectory | None = None
    log = Path()

    @classmethod
    def setUpClass(cls) -> None:
        binary = volucer_binary()
        if binary is None:
            raise AssertionError(
                "VOLUCER_E2E=1 but no volucer binary was found; set VOLUCER_BIN"
            )
        cls.root = tempfile.TemporaryDirectory(prefix="volucer-py-roll-")
        root = Path(cls.root.name)
        (root / "app.py").write_text("# served by the attached worker\n", encoding="utf-8")

        cls.log = root / "masters.log"
        cls.relay_path = root / "relay.sock"
        cls.port = free_port()
        cls.status = free_port()

        script = root / "master.py"
        script.write_text(HANDOVER_SUPERVISOR.format(sdk=str(SDK_ROOT)), encoding="utf-8")

        config = root / "volucer.toml"
        config.write_text(
            "\n".join(
                [
                    "[server]",
                    'default_backend = "py"',
                    f'http = "127.0.0.1:{cls.port}"',
                    f'document_root = "{root.as_posix()}"',
                    'front_controller = "app.py"',
                    'script_extensions = ["py"]',
                    "",
                    "[status]",
                    f'listen = "127.0.0.1:{cls.status}"',
                    'allow = ["workers.list", "workers.restart"]',
                    "",
                    "[backends.py]",
                    'kind = "attach"',
                    f'relay = "unix:{cls.relay_path.as_posix()}"',
                    "workers = 2",
                    # No `relay` on the command: volucer exports `VOLUCER_RELAY_SOCKET`,
                    # which the master reads, so the address is written once.
                    f'command = "{sys.executable} {script} {cls.log}"',
                    "max_requests = 1000",
                ]
            ),
            encoding="utf-8",
        )
        cls.config = config
        cls.server = subprocess.Popen(
            [binary, "serve", "--config", str(config)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        cls.wait_for_http()

    @classmethod
    def wait_for_http(cls) -> None:
        deadline = time.time() + 60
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
            "the server never answered within 60s\n"
            f"--- config ---\n{cls.config.read_text(encoding='utf-8')}\n"
            f"--- masters log ---\n{cls.masters()}\n"
            f"--- stdout ---\n{out.decode(errors='replace')}\n"
            f"--- stderr ---\n{err.decode(errors='replace')}"
        )

    @classmethod
    def masters(cls) -> str:
        return cls.log.read_text(encoding="utf-8") if cls.log.is_file() else "<no log>"

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.server is not None and cls.server.poll() is None:
            cls.server.terminate()
            try:
                cls.server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                cls.server.kill()
                cls.server.wait(timeout=5)
        if cls.root is not None:
            cls.root.cleanup()

    def test_a_restart_hands_the_pool_to_a_newer_master(self) -> None:
        # Before the roll: volucer started exactly one master, and the pool answers from it.
        status, _, body = http_get(self.port, "/before")
        self.assertEqual(200, status, body)
        before = int(body_field(body, "boot"))
        self.assertGreater(before, 0, "the master volucer started stamped a boot id")
        self.assertTrue(
            self.relay_path.exists(), "the master published the relay it was told to"
        )

        # --- the deployment: `volucer workers restart`, which is what a deploy script runs ---
        rolled = self.roll()

        # The sweep reports `replaced` rather than `stale`, which is the difference between "a
        # new master answered" and "the same one did again". Volucer's exit status is the
        # deploy's own answer, so it is asserted rather than parsed out of the sentence.
        self.assertEqual(
            0,
            rolled.returncode,
            "the roll finished in one pass:\n" + rolled.stdout.decode(errors="replace"),
        )
        self.assertIn("replaced", rolled.stdout.decode(errors="replace"))

        bots = master_boots(self.log)
        self.assertGreaterEqual(len(bots), 2, f"a successor master booted:\n{self.masters()}")

        # And the answer to the question `boot_id` exists for: the pool now runs a *newer*
        # master, so a child forked after this point runs whatever code that master loaded.
        status, _, body = http_get(self.port, "/after")
        self.assertEqual(200, status, body)
        after = int(body_field(body, "boot"))
        self.assertGreater(
            after, before, f"the pool is still on the old master:\n{self.masters()}"
        )

        # The path is still the successor's: the retired predecessor did not unlink it on the
        # way out, which is the bug that leaves a finished roll behind a dead relay.
        self.assertTrue(self.relay_path.exists(), "the relay survived the hand-over")

    def roll(self) -> subprocess.CompletedProcess:
        """`volucer workers restart`, driven through the status route like a deploy script.

        The same code path a signal reaches, and the one a pipeline can actually assert on: the
        command's exit status distinguishes a finished roll from one that left slots behind.
        """
        return subprocess.run(
            [
                volucer_binary(),
                "workers",
                "restart",
                "--config",
                str(self.config),
            ],
            capture_output=True,
            timeout=120,
        )


@unittest.skipUnless(
    should_run(volucer_binary() is not None, e2e_required()),
    "no volucer binary: set VOLUCER_BIN or build the server checkout",
)
class AttachEndToEndTest(unittest.TestCase):
    """The `attach` shape: volucer dials a relay somebody else listens on.

    Every other end-to-end test here drives `kind = "worker"`, where volucer spawns the
    process and owns its stdio — the one case an `attach` deployment never uses. This is the
    test that proves `create()` works on a connection the SDK did **not** open, which is the
    whole of what `attach` asks of an SDK.

    The supervisor is a fixture here rather than :mod:`volucer_worker.supervisor`, on purpose:
    it uses a thread instead of a fork, so this class covers the SDK's contract on every
    platform. `SupervisorEndToEndTest` below covers the fork itself, where the platform has
    one.

    `max_requests = 2` is deliberate: it makes recycling observable inside one server run,
    without which the test would only ever exercise the first connection.
    """

    supervisor_script = ATTACH_SUPERVISOR
    extra_args: tuple[str, ...] = ()
    body_prefix = b"attach "
    workers = 1

    server: subprocess.Popen | None = None
    supervisor: subprocess.Popen | None = None
    port = 0
    relay = 0
    root: tempfile.TemporaryDirectory | None = None
    log = Path()

    @classmethod
    def setUpClass(cls) -> None:
        binary = volucer_binary()
        if binary is None:
            raise AssertionError(
                "VOLUCER_E2E=1 but no volucer binary was found; set VOLUCER_BIN"
            )
        cls.root = tempfile.TemporaryDirectory(prefix="volucer-py-attach-")
        root = Path(cls.root.name)
        (root / "app.py").write_text("# served by the attached worker\n", encoding="utf-8")

        cls.log = root / "supervisor.log"
        cls.port = free_port()
        cls.relay = free_port()

        supervisor_script = root / "supervisor.py"
        supervisor_script.write_text(
            cls.supervisor_script.format(sdk=str(SDK_ROOT)), encoding="utf-8"
        )
        cls.supervisor = subprocess.Popen(
            [
                sys.executable,
                str(supervisor_script),
                str(cls.relay),
                str(cls.log),
                *cls.extra_args,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        # The listener has to exist before volucer starts, or the backend fails at startup
        # with "could not connect to its relay" — which is correct behaviour and a confusing
        # test failure, so readiness is waited for rather than raced.
        cls.wait_for_log("ready", cls.supervisor, "the supervisor")

        config = root / "volucer.toml"
        config.write_text(
            "\n".join(
                [
                    "[server]",
                    'default_backend = "py"',
                    f'http = "127.0.0.1:{cls.port}"',
                    f'document_root = "{root.as_posix()}"',
                    'front_controller = "app.py"',
                    'script_extensions = ["py"]',
                    "",
                    "[backends.py]",
                    'kind = "attach"',
                    f'relay = "127.0.0.1:{cls.relay}"',
                    f"workers = {cls.workers}",
                    "max_requests = 2",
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
            f"--- supervisor log ---\n{cls.log.read_text(encoding='utf-8')}\n"
            f"--- stdout ---\n{out.decode(errors='replace')}\n"
            f"--- stderr ---\n{err.decode(errors='replace')}"
        )

    @classmethod
    def wait_for_log(cls, needle: str, process: subprocess.Popen | None, what: str) -> None:
        deadline = time.time() + 30
        while time.time() < deadline:
            if cls.log.is_file() and needle in cls.log.read_text(encoding="utf-8"):
                return
            if process is not None and process.poll() is not None:
                _, err = process.communicate(timeout=5)
                raise AssertionError(
                    f"{what} exited before saying {needle!r}:\n"
                    + err.decode(errors="replace")
                )
            time.sleep(0.05)
        raise AssertionError(f"{what} never said {needle!r}")

    @classmethod
    def tearDownClass(cls) -> None:
        # volucer first: closing its slots is how the supervisor's children are asked to
        # stop, so the other order would strand them mid-request — and a stranded child keeps
        # the supervisor's stderr pipe open, which `communicate` would then wait on forever.
        for process in (cls.server, cls.supervisor):
            if process is None:
                continue
            process.terminate()
            try:
                # `wait`, not `communicate`: a forked child inherits these pipes, so the
                # read end does not see EOF when the master exits. Waiting for the process
                # itself is the question being asked.
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        if cls.root is not None:
            cls.root.cleanup()

    def test_a_request_reaches_the_attached_worker(self) -> None:
        status, _, body = http_get(self.port, "/hello")
        self.assertEqual(200, status, body)
        self.assert_body("/hello", body)

    def assert_body(self, path: str, body: bytes) -> None:
        """The exact body this class's supervisor answers with."""
        self.assertEqual(self.body_prefix + path.encode() + b"\n", body)

    def assert_recycle_evidence(self) -> None:
        """The evidence that the recycle was a reconnect rather than a lucky retry.

        Overridden by each supervisor: the fixture reports its own log lines, while the SDK
        supervisor reports a pid per child. Both answer the same question — did volucer *dial
        again*, and did the worker it left behind exit cleanly?
        """
        self.wait_for_log("accepted", self.supervisor, "the supervisor")
        deadline = time.time() + 10
        while time.time() < deadline:
            if "clean" in self.log.read_text(encoding="utf-8"):
                break
            time.sleep(0.05)
        lines = self.log.read_text(encoding="utf-8")
        self.assertNotIn("raised", lines, f"the worker did not exit cleanly:\n{lines}")
        self.assertIn("clean", lines, f"the worker never reported a clean exit:\n{lines}")
        self.assertGreaterEqual(
            lines.count("accepted"),
            2,
            f"recycling did not dial the relay again:\n{lines}",
        )

    def test_recycling_reconnects_and_the_supervisor_exits_cleanly(self) -> None:
        # Four requests over `max_requests = 2` means two connections: requests one and two
        # share the first, three and four use the one volucer dials after closing it. A
        # broken recycle shows up as a failed third request rather than as a subtle drift.
        for index in range(4):
            status, _, body = http_get(self.port, f"/r{index}")
            self.assertEqual(200, status, body)
            self.assert_body(f"/r{index}", body)

        self.assert_recycle_evidence()


@unittest.skipUnless(
    should_run(volucer_binary() is not None, e2e_required()) and hasattr(os, "fork"),
    "the supervisor needs os.fork(); set VOLUCER_BIN and run on Unix",
)
class SupervisorEndToEndTest(AttachEndToEndTest):
    """The SDK's own prefork supervisor, which is the half `attach` needs on Unix.

    Separate from `AttachEndToEndTest` because it is the *fork* under test rather than the
    plumbing around it: the fixture there is a thread, so it works on Windows, and this one
    cannot. Every request is served by a different child, which is the property that makes
    `attach` cheaper than `worker` — one boot, shared copy-on-write.
    """

    supervisor_script = SDK_SUPERVISOR
    body_prefix = b"attach "
    workers = 2

    def assert_body(self, path: str, body: bytes) -> None:
        """The SDK supervisor's body, which appends the serving child's pid.

        A prefix plus a pid rather than an exact string, because the pid is the evidence this
        class is about: it is how "a different child served each connection" becomes observable
        from outside the server.
        """
        prefix, _, tail = body.partition(b" pid=")
        self.assertEqual(self.body_prefix + path.encode() + b"\n", prefix + b"\n", body)
        self.assertTrue(tail.strip().isdigit(), f"no pid in the body: {body!r}")

    def assert_recycle_evidence(self) -> None:
        """The SDK supervisor's evidence: distinct child pids across the recycle.

        `max_requests = 2` over four requests means volucer dialled twice, so at least two
        children must have served. A supervisor that never re-forked would show one pid, and
        one that leaked would show a zombie rather than a live child.
        """
        pids = set()
        for index in range(4, 8):
            status, _, body = http_get(self.port, f"/again{index}")
            self.assertEqual(200, status, body)
            pids.add(body.decode().split("pid=")[1].strip())
        self.assertGreater(len(pids), 1, f"the supervisor stopped forking: {pids}")

    def test_each_request_is_served_by_a_different_child(self) -> None:
        pids = set()
        for index in range(6):
            status, _, body = http_get(self.port, f"/pid{index}")
            self.assertEqual(200, status, body)
            pids.add(body.decode().split("pid=")[1].strip())

        # One connection per child, because volucer's `workers = 2` dials twice and each
        # `accept()` forks. A pool that reused one child would show one pid here, and that
        # would mean the supervisor is queueing rather than forking.
        self.assertGreater(len(pids), 1, f"every request was served by the same child: {pids}")

    def test_no_child_is_left_as_a_zombie(self) -> None:
        # The zombie is the failure mode a fork-and-forget supervisor has: one per connection,
        # invisible until the process table fills. `ps` is the only honest witness.
        for index in range(6):
            http_get(self.port, f"/z{index}")
        time.sleep(1)

        states = subprocess.run(
            ["ps", "-o", "stat=", "--ppid", str(self.supervisor.pid)],
            capture_output=True,
            text=True,
        ).stdout.split()
        self.assertNotIn("Z", states, f"the supervisor left zombies behind: {states}")


class RelayResolutionTest(unittest.TestCase):
    """Where the supervisor's relay address comes from.

    Needs no `fork` and no socket, so it runs on every platform — which matters, because the
    rule it covers is the one a deployment relies on and Windows is where a mistyped unit file
    is most likely to be found.
    """

    def test_the_argument_wins_over_the_environment(self) -> None:
        with mock.patch.dict(os.environ, {supervisor.RELAY_ENV: "unix:/from-env.sock"}):
            self.assertEqual("unix:/from-arg.sock", supervisor.relay_value("unix:/from-arg.sock"))

    def test_the_environment_is_the_fallback(self) -> None:
        with mock.patch.dict(os.environ, {supervisor.RELAY_ENV: "  unix:/from-env.sock  "}):
            self.assertEqual("unix:/from-env.sock", supervisor.relay_value(None))
            self.assertEqual(
                "unix:/from-env.sock",
                supervisor.relay_value("   "),
                "a blank argument is absent, not an address",
            )

    def test_neither_place_set_is_none(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(supervisor.relay_value(None))

    def test_an_empty_value_means_unset(self) -> None:
        # `Environment=VOLUCER_RELAY_SOCKET=` in a unit file and a shell's
        # `export VOLUCER_RELAY_SOCKET=` both produce this, and reporting it as an empty
        # address would send the operator looking for a typo in a file that never mentions it.
        with mock.patch.dict(os.environ, {supervisor.RELAY_ENV: "   "}):
            self.assertIsNone(supervisor.relay_value(None))

    @unittest.skipUnless(hasattr(os, "fork"), "serve() refuses Windows for the missing fork first")
    def test_serve_refuses_a_missing_relay_by_name(self) -> None:
        # Checked before `listen` touches the filesystem, so the message is what the operator
        # sees rather than a connect failure naming a path nobody wrote.
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            supervisor, "listen"
        ) as listen:
            with self.assertRaises(ValueError) as caught:
                supervisor.serve(None, lambda request, worker: None)
            self.assertIn(supervisor.RELAY_ENV, str(caught.exception))
            listen.assert_not_called()


class RelayPublicationTest(unittest.TestCase):
    """``listen()`` must never leave the configured path absent, and never delete a live one.

    Two deployment bugs come from doing it the obvious way, and both are hand-over bugs rather
    than tidiness. ``unlink(path)`` before the bind means a cold-starting successor deletes the
    socket a *running* master owns; an unconditional ``unlink(path)`` on the way out means a
    drained predecessor deletes its successor's. The fix in both directions is to bind a
    temporary name and ``rename()`` it into place, which is atomic and which a live listener
    survives — its inode stays reachable through the descriptors it already holds.

    No ``fork`` is needed for any of this, only the ``AF_UNIX`` transport, so the class is gated
    on that rather than on the platform: the property under test is the rename.
    """

    def setUp(self) -> None:
        self.root = tempfile.TemporaryDirectory(prefix="volucer-listen-")
        self.path = Path(self.root.name) / "relay.sock"
        self.relay = "unix:" + str(self.path)

    def tearDown(self) -> None:
        self.root.cleanup()

    @unittest.skipUnless(hasattr(socket, "AF_UNIX"), "no AF_UNIX on this platform")
    def test_a_stale_file_is_replaced_rather_than_refused(self) -> None:
        # What a crashed run leaves behind. The old `unlink` existed for this, and the rename
        # has to keep doing it — otherwise a supervisor could not restart after a crash.
        self.path.write_text("not a socket", encoding="utf-8")

        listener = supervisor.listen(self.relay)
        try:
            self.assertTrue(self.path.exists(), "the relay exists under its configured name")
            self.assertFalse(
                Path(f"{self.path}.{os.getpid()}.new").exists(),
                "the temporary name it was bound to is gone, so the rename left nothing behind",
            )
        finally:
            listener.close()

    @unittest.skipUnless(hasattr(socket, "AF_UNIX"), "no AF_UNIX on this platform")
    def test_a_successor_publishes_the_same_path_without_disturbing_the_predecessor(
        self,
    ) -> None:
        first = supervisor.listen(self.relay)
        first_inode = os.stat(self.path).st_ino

        # The successor. Same path, and the predecessor's listener stays open — which is
        # exactly the shape of a hand-over.
        second = supervisor.listen(self.relay)
        second_inode = os.stat(self.path).st_ino

        try:
            self.assertNotEqual(
                first_inode,
                second_inode,
                "the successor is a genuinely different socket, not the same node rebound",
            )
            self.assertNotEqual(
                supervisor._inode_of(self.relay),
                first_inode,
                "the path leads to the successor now, so reading it again sees a change",
            )

            # The path now leads to the successor, and a dial reaches it.
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as dialled:
                dialled.settimeout(2)
                dialled.connect(str(self.path))
                accepted, _ = second.accept()
                accepted.close()

            # The predecessor still owns a live listener on its own inode. Nothing was queued
            # on it, because nothing dialled that inode — which is why a drain drops no request
            # rather than merely finishing quickly.
            first.settimeout(0.05)
            with self.assertRaises((TimeoutError, socket.timeout)):
                first.accept()
        finally:
            first.close()
            second.close()

    @unittest.skipUnless(hasattr(socket, "AF_UNIX"), "no AF_UNIX on this platform")
    def test_closing_a_listener_leaves_the_path_for_whoever_owns_it_next(self) -> None:
        # Only `serve()`'s teardown removes the path, and then only while it is still its own.
        # Asserted separately so the "does it remove the relay" question stays answered in one
        # place: the hand-over test above asserts the precondition of that rule, not the rule.
        listener = supervisor.listen(self.relay)
        listener.close()
        self.assertTrue(self.path.exists())

    @unittest.skipUnless(hasattr(socket, "AF_UNIX"), "no AF_UNIX on this platform")
    def test_listening_never_unlinks_the_configured_path(self) -> None:
        """The successor must not delete the socket a *running* predecessor is serving from.

        Observed rather than inferred: `os.unlink` is instrumented for the duration of one
        `listen()`, and the configured path is never among the names passed to it. That is a
        stronger statement than "the path exists afterwards", because the unlink and the bind
        are two syscalls — a path that is deleted and immediately rebound exists again, and
        every dial in between fails with `ENOENT`. That gap is exactly the defect `rename(2)`
        removes, and only an assertion about *what was unlinked* can see it.

        The temporary name, by contrast, is unlinked: a leftover from a crashed process whose
        pid was reused is not ours and nothing is listening on it.
        """
        real_unlink = os.unlink
        removed: list[str] = []

        def recording_unlink(target: str | os.PathLike[str]) -> None:
            removed.append(os.fspath(target))
            real_unlink(target)

        with mock.patch.object(supervisor.os, "unlink", recording_unlink):
            listener = supervisor.listen(self.relay)
        try:
            self.assertTrue(
                self.path.exists(), "the relay is published under its configured name"
            )
        finally:
            listener.close()

        self.assertNotIn(
            str(self.path),
            removed,
            "the configured path was unlinked during listen(), which is the hand-over gap: a "
            "successor would delete the socket its predecessor is still serving from",
        )
        self.assertIn(
            f"{self.path}.{os.getpid()}.new",
            removed,
            "the temporary name is ours to remove, and a stale one must not block the bind",
        )

    def test_a_tcp_relay_has_no_inode_and_no_path(self) -> None:
        # `None` is the answer that makes the ownership comparison vacuous for `host:port`,
        # where a successor binds its own socket and the two cannot collide.
        self.assertIsNone(supervisor._inode_of("127.0.0.1:2114"))

    def test_a_vanished_path_reads_as_none_rather_than_raising(self) -> None:
        # Between a successor's unlink of its temporary name and nobody having renamed yet,
        # the path can be legitimately absent. Raising there would crash a draining master.
        self.assertIsNone(
            supervisor._inode_of("unix:" + str(Path(self.root.name) / "gone.sock"))
        )


class BootIdTest(unittest.TestCase):
    """The stamp a master shares with its children, and what an unstamped worker reports.

    ``0`` is not a boot time and the server is careful not to treat it as one: it reports the
    slot as *unknown*. Treating it as a timestamp would make every worker on an SDK that
    predates the field look like the oldest in the pool, so a deployment that had never been
    restarted would read as one that had.
    """

    def test_an_unstamped_process_reports_zero(self) -> None:
        with mock.patch.object(supervisor, "_BOOT_ID", 0):
            self.assertEqual(0, supervisor.boot_id())

    def test_the_stamp_happens_once_and_is_a_time_in_the_past(self) -> None:
        with mock.patch.object(supervisor, "_BOOT_ID", 0):
            before = int(round(time.time() * 1000))
            first = supervisor._boot_id_once()
            second = supervisor._boot_id_once()
            after = int(round(time.time() * 1000))

        self.assertEqual(first, second, "a single master stamps exactly one boot")
        self.assertGreaterEqual(first, before)
        self.assertLessEqual(first, after, "a time in the past, so two masters can be ordered")

    def test_the_stamp_is_ordered_rather_than_opaque(self) -> None:
        # The server's readiness gate is `ack.boot_id > threshold`, which a uuid could never
        # satisfy and an unordered id would satisfy by accident.
        with mock.patch.object(supervisor, "_BOOT_ID", 0):
            self.assertGreater(supervisor._boot_id_once(), 0)
        self.assertTrue(
            isinstance(supervisor.boot_id(), int),
            "an int crosses the wire as a JSON number the server decodes into u64",
        )


class GuardTest(unittest.TestCase):
    """The skip predicate, which was written backwards and shipped that way.

    Worth a test of its own rather than a note, because it failed in the direction that looks
    fine. With ``VOLUCER_E2E=1`` set — what CI does — and no binary, the old
    ``volucer_binary() or not e2e_required()`` evaluated ``False or False`` and **skipped**.
    A skipped end-to-end test is the same green as a passing one, so the CI job whose entire
    purpose is to prove the protocol against the real server proved nothing. It never
    surfaced because that job was already red for an unrelated reason.
    """

    def test_the_suite_runs_whenever_it_could_do_something(self) -> None:
        # A binary: run, whether or not a skip would be tolerated.
        self.assertTrue(should_run(True, False))
        self.assertTrue(should_run(True, True))
        # No binary but a skip is a failure: run, so setUpClass reports the missing binary.
        self.assertTrue(should_run(False, True))

    def test_the_suite_skips_only_when_there_is_nothing_to_do(self) -> None:
        # The one permitted skip. The old predicate's inverse produced this answer for the
        # `(False, True)` case above, which is the regression.
        self.assertFalse(should_run(False, False))

    def test_e2e_required_reads_the_variable_ci_sets(self) -> None:
        with mock.patch.dict(os.environ, {"VOLUCER_E2E": "1"}):
            self.assertTrue(e2e_required())
        with mock.patch.dict(os.environ, {"VOLUCER_E2E": "0"}):
            self.assertFalse(e2e_required(), "only 1 counts; 0 is not a requirement")
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertFalse(e2e_required(), "unset is not a requirement")


if __name__ == "__main__":
    unittest.main()


if __name__ == "__main__":
    unittest.main()
