"""A prefork supervisor for volucer's `attach` backend.

The other half of `attach`. volucer only *dials* a relay in this mode — it starts no process
at all — because the fork has to happen in the application's own process: a PHP process
cannot pass a file descriptor to another process (`ext/sockets` has no `SCM_RIGHTS`), so the
side that owns the listening socket has to be the side that owns the fork. The same is true
of the Python SDK, for a different reason: `os.fork()` after threads exist is unsafe, and a
library cannot know when that is. So the fork belongs in the supervisor, and the supervisor
belongs to the application.

Usage::

    from myapp import application
    from volucer_worker import supervisor, wsgi

    supervisor.serve(
        "unix:/run/app/workers.sock",
        wsgi.call(application),
        children=16,
    )

The relay may also be `host:port`, which is what a supervisor in another container needs;
`unix:` matters because a loopback TCP relay pays Nagle/delayed-ACK unless both ends set
`TCP_NODELAY`, and an `AF_UNIX` socket has no Nagle to disable.

**Unix only.** `os.fork()` does not exist on Windows, and `serve()` refuses there rather
than silently degrading to one process. On Windows use `kind = "worker"` (volucer spawns
the processes) or `kind = "upstream"`.

**Boot before the fork.** Whatever the handler closes over is inherited by every child — a
framework's container, imported modules, a template cache — so build it before calling
`serve()`. What must *not* be built before the fork is an open connection: every child would
inherit it and they would read from it in turns. Open those per child, lazily, on the first
request.
"""

from __future__ import annotations

import os
import signal
import socket
import sys
import time
from typing import Any, Callable

from .worker import RELAY_ENV, Worker

#: The `unix:` prefix volucer's configuration uses for a path relay.
UNIX_PREFIX = "unix:"

#: How long ``accept`` waits before the master reaps children and looks again.
#:
#: It costs a caller nothing: ``accept`` returns the instant a connection is pending, so this
#: only bounds how long the master sleeps when no traffic is arriving — which is exactly when
#: it needs to be reaping.
ACCEPT_TIMEOUT = 0.5

#: How long to wait when every child slot is busy.
SLOT_BACKOFF = 0.005

#: This master's generation, as unix milliseconds, stamped before its first fork.
#:
#: Children report it as ``boot_id`` in ``HELLO_ACK``, which is what lets a deployment tell
#: whether a pool has turned over. ``0`` means "no master stamped one" — the honest answer for
#: a worker volucer spawned itself, and what the server reports as *unknown* rather than as the
#: oldest boot in the pool.
_BOOT_ID = 0

#: The signals this master catches, and the ones its children must get defaults for.
_SIGNAL_NAMES = ("SIGTERM", "SIGINT", "SIGUSR1", "SIGUSR2", "SIGHUP")


def boot_id() -> int:
    """This process's boot id; ``0`` until :func:`serve` stamps it."""
    return _BOOT_ID


def _boot_id_once() -> int:
    """Stamp the boot id if this is the first call, and return it."""
    global _BOOT_ID
    if _BOOT_ID == 0:
        _BOOT_ID = int(round(time.time() * 1000))
    return _BOOT_ID


def relay_path(relay: str) -> str | None:
    """The filesystem path of a `unix:` relay, or ``None`` for a TCP one."""
    relay = relay.strip()
    if relay.startswith(UNIX_PREFIX):
        return relay[len(UNIX_PREFIX) :]
    return None


def relay_value(relay: str | None = None) -> str | None:
    """The relay to listen on: the argument, else the environment, else ``None``.

    ``None`` rather than an exception, because whether a missing relay is an error depends on
    the caller. :func:`serve` turns it into a startup failure naming both places; a test or an
    embedding application may want to decide for itself.

    The trimming rule is :func:`volucer_worker.worker.socket_address`'s, deliberately: an empty
    value is what a shell produces from ``VOLUCER_RELAY_SOCKET=``, and reporting it as an empty
    address would send the operator looking for a typo in a file that never mentions the key.

    Named ``relay_value`` rather than ``relay`` so it does not shadow the local that every
    function here already calls ``relay`` — a module-level function and a parameter of the same
    name is the kind of collision that reads fine and fails confusingly.
    """
    if relay is not None:
        relay = relay.strip()
        if relay:
            return relay

    address = os.environ.get(RELAY_ENV)
    if address is None:
        return None
    address = address.strip()
    return address or None


def listen(relay: str) -> socket.socket:
    """Bind and listen on a relay, publishing a unix path without a gap.

    A unix socket path is a *file*, and binding one that already exists fails with
    ``EADDRINUSE`` — so a supervisor restarted after a crash could never come up. Unlinking
    first is what every Unix server does, and it is safe here because this process is meant
    to be the only listener on that path: a live supervisor would hold the socket, and the
    bind would fail rather than two processes sharing one relay.

    **What unlinking first breaks is the hand-over.** A successor that unlinks the configured
    path before binding it deletes the socket a *running* predecessor is still serving from,
    and every re-dial between the unlink and the bind fails with ``ENOENT``. So the socket is
    bound under a name unique to this process and then ``rename(2)``d onto the configured path,
    which is atomic: at no instant is the path absent, and a listener that already held the
    path keeps its inode reachable through the descriptors it has open. :func:`serve` compares
    that inode afterwards to answer "does the path still lead to me?".
    """
    path = relay_path(relay)
    if path is None:
        host, _, port = relay.rpartition(":")
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((host or "127.0.0.1", int(port)))
        listener.listen(128)
        listener.settimeout(ACCEPT_TIMEOUT)
        return listener

    # Unique per process, so two successors racing cannot collide on it: whichever rename
    # lands last owns the path, and the loser notices at the next `stat()` and drains.
    temporary = f"{path}.{os.getpid()}.new"

    # A leftover from a previous run whose pid has been reused. It is not ours and nothing is
    # listening on it: a `unix:` bind fails rather than sharing an existing socket.
    try:
        os.unlink(temporary)
    except FileNotFoundError:
        pass

    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        listener.bind(temporary)
        listener.listen(128)
        try:
            os.replace(temporary, path)
        except OSError as error:
            raise RuntimeError(
                f"cannot publish the relay at {path}: the rename from {temporary} failed"
            ) from error
    except BaseException:
        listener.close()
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise

    listener.settimeout(ACCEPT_TIMEOUT)
    return listener


def _inode_of(relay: str) -> int | None:
    """The inode of the relay path, or ``None`` for a TCP relay or a vanished path.

    Compared before and after a hand-over, which is the only way to answer "does the path still
    lead to me?" without a lock file and a second protocol. Python's ``os.stat`` is a syscall
    every time — unlike PHP's ``stat`` cache, which needs clearing — so the value is always
    fresh.

    **Stat the path, never the descriptor.** ``os.fstat()`` on a bound unix socket answers with
    the *sockfs* inode, which is a different number from the inode the filesystem node carries
    (measured: 6054543 against 4371 for the same socket). ``rename(2)`` moves the filesystem
    node and leaves its inode alone, so the path's number is the one that survives a hand-over
    and the descriptor's is one that never appears on a path at all.
    """
    path = relay_path(relay)
    if path is None:
        return None
    try:
        return os.stat(path).st_ino
    except OSError:
        return None


def serve(
    relay: str | None,
    handler: Callable[[Any, Worker], Any],
    *,
    children: int = 0,
) -> None:
    """Listen on ``relay`` and fork one child per accepted connection.

    ``handler`` is the same callable :meth:`Worker.run` takes, so a WSGI application is
    ``wsgi.call(application)``.

    ``relay`` may be ``None``, in which case :func:`relay_value` reads
    ``VOLUCER_RELAY_SOCKET``. That is
    the form a deployment should use: the server reads the same variable for its ``relay``, so
    the address is written once instead of in two files that nothing keeps in sync. A value
    passed here still wins, so a script that names its own socket keeps meaning what it says.

    ``children`` caps how many children may run at once, not a queue depth. ``0`` — the
    default — means **no cap**, which is what an ``attach`` deployment wants: volucer dials the
    relay exactly ``workers`` times at startup and holds one connection per slot, so the live
    children are already bounded by that number. A cap is only useful to reserve memory for
    *other* processes on the host, and a cap **below** ``workers`` is not a queue — it is a
    startup failure, because the surplus dials sit unaccepted in the listen backlog while the
    pool waits for a handshake no child is there to send.

    Each child serves exactly one connection and exits, which is what makes recycling cheap
    and the assignment exact: volucer closes a slot, the child sees end-of-file and exits,
    and this loop forks a replacement for the next connection.

    The master runs until it is asked to stop. ``SIGTERM``/``SIGINT`` and ``SIGUSR2`` stop it
    accepting, close the listener, remove the socket file, and wait briefly for the children
    already serving — the graceful half of what a service manager expects. It also stops when
    a *successor* master renames its own listener over the relay path, which is what a
    hand-over is; the predecessor's own inode stays reachable for the connections it already
    holds, so nothing in flight is dropped.
    """
    if not hasattr(os, "fork"):  # pragma: no cover - Windows
        raise RuntimeError(
            "volucer_worker.supervisor needs os.fork(), which this platform does not "
            "have; use a `worker` or `upstream` backend here, or run the supervisor on Unix"
        )

    if children < 0:
        raise ValueError(f"children must be 0 (no cap) or greater, got {children}")

    # Resolved before the fork, so a missing address is one startup error rather than one per
    # child — and so `listen` is never handed `None`.
    address = relay_value(relay)
    if address is None:
        raise ValueError(
            "no relay to listen on: pass one to supervisor.serve(), or set "
            f"{RELAY_ENV} — the same variable the server reads for its `relay`, "
            'e.g. "unix:/run/app/workers.sock"'
        )

    limit = children if children > 0 else None
    listener = listen(address)

    # The inode this master published, read the moment the rename made it ours. A TCP relay has
    # no path and therefore no inode: `None` means "this master owns no path", which is also the
    # answer for a `host:port` relay, where a successor binds its own socket and the two cannot
    # collide.
    #
    # Read from the *path*, not from the listener's descriptor: `os.fstat()` on a bound unix
    # socket answers with the sockfs inode, a different number from the one the filesystem node
    # carries, and only the latter survives `rename(2)` and appears on a path. Nothing can have
    # taken the path between `listen` returning and this line, because this process is the one
    # that just renamed onto it.
    owned = _inode_of(address)

    # Stamped before the first fork, so every child inherits this one value and reports it as
    # the master it came from. See :data:`_BOOT_ID`.
    _boot_id_once()

    stopping = False

    def request_stop(*_args: Any) -> None:
        # Only a flag: the accept loop owns the teardown, because closing the listener from a
        # signal handler while `accept` is inside it is a race worth not having.
        nonlocal stopping
        stopping = True

    _on_termination(request_stop)

    _announce(address, limit)

    live: set[int] = set()
    try:
        while not stopping:
            _reap(live)

            # **Has a successor taken the path?** A hand-over renames a new listener over the
            # configured path, which leaves this master's inode reachable only through the
            # connections it already holds. Nothing can arrive here again, so the honest thing
            # is to stop accepting and let the children that are already serving finish — the
            # same drain a signal asks for, discovered without one.
            #
            # Asked here rather than on a timer because this loop already wakes every
            # `ACCEPT_TIMEOUT`, and asked *after* `_reap` so a drained predecessor exits as soon
            # as its last child does.
            if owned is not None and _inode_of(address) != owned:
                _warn("the relay was taken over by another master; draining")
                stopping = True
                continue

            if limit is not None and len(live) >= limit:
                time.sleep(SLOT_BACKOFF)
                continue

            try:
                connection, _ = listener.accept()
            except (TimeoutError, socket.timeout):
                # Nothing pending. The loop comes back here to reap, which is the reason the
                # timeout exists rather than blocking forever in `accept`.
                continue
            except InterruptedError:  # pragma: no cover - PEP 475 retries these
                continue

            child = os.fork()
            if child:
                # The *master* must close its copy. An inherited fd is not reference counted
                # by the protocol: leaving it open here means the child's end-of-file never
                # happens, so a recycled slot would hang instead of reconnecting.
                connection.close()
                live.add(child)
                continue

            # --- the child ---
            listener.close()
            _serve_one(connection, handler, _boot_id_once())
    finally:
        listener.close()

        # **Only remove the path if it is still ours.** A predecessor that drained because a
        # successor renamed over the path must leave that path alone: an unconditional
        # `unlink()` here deleted the *successor's* socket, and every dial after it failed with
        # "no such file" — a hand-over that looked complete and had a broken relay behind it.
        # The comparison is the whole fix, and it keeps a plain stop working, because a master
        # that stopped with nobody taking over still owns the path and still removes it.
        path = relay_path(address)
        if path is not None and (owned is None or _inode_of(address) == owned):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
        _wait_for(live, timeout=5.0)


def _serve_one(
    connection: socket.socket,
    handler: Callable[[Any, Worker], Any],
    boot: int = 0,
) -> None:
    """Serve one connection in a forked child, then exit.

    ``makefile`` is not optional: the worker reads and writes *file-like* streams, and a
    ``socket`` has neither ``read`` nor ``write``. Handing the socket over directly — which
    is what the PHP supervisor does, because PHP streams *are* file-like — fails with
    ``AttributeError: 'socket' object has no attribute 'read'``.

    ``boot`` is the master's stamp, so what the child reports is the boot it is a copy of
    rather than its own start time — a per-child value would make every recycle look like a
    deployment.

    ``os._exit`` rather than a normal return, and that is deliberate twice over: interpreter
    shutdown would run the master's ``atexit`` handlers once per child, and it would flush
    buffers the master had already written, so every child would write them again — the
    classic duplicated-output bug of a forked server.
    """
    code = 0
    try:
        _restore_signals()
        worker = Worker.create(
            connection.makefile("rb", buffering=0),
            connection.makefile("wb", buffering=0),
        )
        worker.set_boot_id(boot)
        worker.run(handler)
    except BaseException as error:  # noqa: BLE001 - a child must never take the master down
        try:
            sys.stderr.write(f"[volucer] worker exited: {type(error).__name__}: {error}\n")
            sys.stderr.flush()
        except (OSError, ValueError):
            pass
        code = 1
    finally:
        try:
            connection.close()
        except OSError:
            pass
        os._exit(code)


def _on_termination(handler: Callable[..., None]) -> None:
    """Install the master's signal handlers, where the platform allows it.

    ``SIGTERM``, ``SIGINT`` and ``SIGUSR2`` all request a graceful drain, and ``SIGUSR2`` is
    the one a hand-over sends: a successor is already listening when it arrives, so the
    predecessor stops accepting and lets the children it forked finish. ``SIGHUP`` and
    ``SIGUSR1`` are answered with guidance rather than ignored, because an operator who
    reaches for them is reaching for the wrong process.

    ``signal.signal`` only works on the main thread of the main interpreter, so a supervisor
    started from a thread — a test, or an application embedding it — would otherwise fail at
    startup with ``ValueError`` for a feature it does not need. There the caller stops it by
    other means (closing the listener, ending the process), which is why the absence of a
    signal handler is not an error.
    """
    try:
        for name in ("SIGTERM", "SIGINT", "SIGUSR2"):
            number = getattr(signal, name, None)
            if number is not None:
                signal.signal(number, handler)
        # Named rather than silent: the two an operator is most likely to reach for, with the
        # answer that says which process they belong to instead.
        for name, advice in (
            ("SIGHUP", "no configuration to reload; send SIGUSR2 to hand over to a new master"),
            ("SIGUSR1", "the access log belongs to volucer, which reopens it on SIGHUP"),
        ):
            number = getattr(signal, name, None)
            if number is not None:
                signal.signal(number, _ignored(f"{name} ignored: {advice}"))
    except (ValueError, OSError):  # pragma: no cover - not the main thread
        return


def _restore_signals() -> None:
    """Give the child default dispositions for every signal the master catches.

    Every one of them, not only the two that stop it: a child that inherited the master's
    ``SIGHUP`` handler — which only prints a message and returns — would ignore a signal
    aimed at the process group and outlive the master that is supposed to be its parent.
    """
    for name in _SIGNAL_NAMES:
        number = getattr(signal, name, None)
        if number is None:
            continue
        try:
            signal.signal(number, signal.SIG_DFL)
        except (ValueError, OSError):  # pragma: no cover - not the main thread
            return


def _reap(live: set[int]) -> None:
    """Reap every child that has exited, dropping it from ``live``.

    A child that exits stays a zombie until its parent waits for it, so a supervisor that
    only accepts and forks grows one per connection — measured at exactly 10 zombies for 10
    connections on the PHP side. ``WNOHANG`` in a loop is what keeps this from blocking in
    the middle of the accept loop.
    """
    for pid in _wait_any(nohang=True):
        live.discard(pid)


def _wait_any(*, nohang: bool) -> list[int]:
    """Every child that can be collected right now (or that exits, when ``nohang`` is False)."""
    collected: list[int] = []
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG if nohang else 0)
        except ChildProcessError:
            return collected
        except InterruptedError:  # pragma: no cover - PEP 475 retries these
            continue
        if pid == 0:
            return collected
        collected.append(pid)


def _wait_for(live: set[int], *, timeout: float) -> None:
    """Give the children already serving a bounded chance to finish.

    Bounded because a child may be mid-request and the service manager will escalate
    anyway; an unbounded wait would turn a shutdown into a hang.
    """
    deadline = time.monotonic() + timeout
    while live and time.monotonic() < deadline:
        for pid in _wait_any(nohang=True):
            live.discard(pid)
        if live:
            time.sleep(SLOT_BACKOFF)


def _announce(relay: str, children: int | None) -> None:
    """Write the one readiness line a deployment needs.

    A unit file or a container healthcheck can wait for this line rather than guessing, and
    it is on stderr because stdout belongs to whatever the application might print.
    """
    cap = "no child cap" if children is None else f"{children} children at most"
    _warn(f"listening on {relay} ({cap})")


def _warn(message: str) -> None:
    """One diagnostic line on stderr, where a write failure is not itself a failure."""
    try:
        sys.stderr.write(f"[volucer] {message}\n")
        sys.stderr.flush()
    except (OSError, ValueError):  # pragma: no cover - a closed or broken stderr
        pass


def _ignored(message: str) -> Callable[..., None]:
    """A signal handler that reports once and changes nothing.

    Returned rather than declared inline because a lambda in a loop over signals would bind
    the *last* message to every handler — the classic late-binding closure.
    """

    def handle(*_args: Any) -> None:
        _warn(message)

    return handle


__all__ = [
    "RELAY_ENV",
    "UNIX_PREFIX",
    "boot_id",
    "listen",
    "relay_path",
    "relay_value",
    "serve",
]
