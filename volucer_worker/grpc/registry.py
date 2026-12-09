"""Loads an application's gRPC service registrations from ``grpc_services.py``.

Registering services is the one piece of a gRPC worker that has nothing to do with a framework. A
dispatcher already carries the resolver that builds handlers, so reading a file and applying what
it returns needs no container at all.

The file sits in the project root and returns a callable receiving the dispatcher::

    # grpc_services.py
    from greeter_pb2 import GreeterService as GreeterServiceImpl

    def register(rpc):
        rpc.service("greeter.v1.Greeter", GreeterServiceImpl)

A **file rather than configuration**, because a handler is a class and configuration is often read
before an application has finished importing; a class behind a lazy import would not be importable
at that point. The file is imported when the worker starts, which is late enough, and it can return
a closure that captures whatever the application built.

The name is the Python convention's -- ``grpc_services.py`` -- rather than the PHP SDK's
``grpc-services.php``, because it is a module that gets imported and a module name has to be a legal
Python identifier.
"""

from __future__ import annotations

import importlib.util
import os
from typing import Callable

from .dispatcher import ServiceDispatcher

#: The file an application puts its registrations in, relative to the project root.
FILE = "grpc_services.py"


def load(dispatcher: ServiceDispatcher, project_root: str) -> ServiceDispatcher:
    """Apply the project's registrations to a dispatcher.

    A project with no file gets its dispatcher back unchanged: every call is then
    ``UNIMPLEMENTED``, which is the truthful answer for an application that has no gRPC services,
    and it means a worker serving both protocols does not need the file to exist.

    A file that does not return a callable is refused rather than ignored. That is a deploy-time
    mistake, and a worker that started anyway would answer ``UNIMPLEMENTED`` to every client with
    nothing to say why.

    :param project_root: Absolute path to the application root, the directory holding the file.
    :raises RuntimeError: when the file exists but does not return a callable.
    """
    path = os.path.join(os.path.normpath(project_root), FILE)

    if not os.path.isfile(path):
        return dispatcher

    module = _import_file(path)
    registrations = getattr(module, "register", module)

    if not callable(registrations):
        raise RuntimeError(f"{FILE} must return or define a callable named register()")

    registrations(dispatcher)

    return dispatcher


def _import_file(path: str) -> object:
    """Import one file by path, without requiring its directory on ``sys.path``."""
    import sys

    name = os.path.splitext(FILE)[0]
    spec = importlib.util.spec_from_file_location(name, path)

    if spec is None or spec.loader is None:  # pragma: no cover - only for an unreadable file
        raise RuntimeError(f"{FILE} could not be imported from {path}")

    module = importlib.util.module_from_spec(spec)

    # **Registered before it runs, not after.** `dataclasses`, `typing.get_type_hints` and anything
    # else that resolves a class by `cls.__module__` looks the module up in `sys.modules`, so a
    # module executed without an entry there makes any `@dataclass` in this file fail with
    # "`NoneType` object has no attribute `__dict__`" -- at worker startup, with nothing to say
    # about the file that caused it. The entry is removed again on failure so a broken file does not
    # leave a half-initialised module behind for the next attempt.
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise

    return module


def from_callable(
    dispatcher: ServiceDispatcher, registrations: Callable[[ServiceDispatcher], None]
) -> ServiceDispatcher:
    """Apply registrations a caller already has, in the same shape :func:`load` produces."""
    registrations(dispatcher)
    return dispatcher
