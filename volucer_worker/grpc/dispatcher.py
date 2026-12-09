"""Registry of gRPC services, and the bridge from a Volucer call to a handler method.

Volucer identifies a call by its path -- ``/pkg.Service/Method`` -- and hands the worker the framed
message the client sent. A gRPC service is a fixed contract, unlike free-form HTTP routes, so
registration is per **service**, not per method, and this class does the three things a handler
should not have to:

- resolve the handler through the application's own container or factory, so a service is written
  with constructor injection exactly like a controller;
- unframe the request, parse it into the method's declared message class, and frame the reply --
  see :mod:`volucer_worker.grpc.framer` and :mod:`volucer_worker.grpc.method`;
- turn a thrown exception into the status code a client reads.

A handler method is any public method whose parameters are ``(ctx, request)`` and whose annotations
name message classes, with a message class as its return type. Methods that do not have that shape
are ignored, so a service may keep helper methods alongside its RPCs.
"""

from __future__ import annotations

from typing import Callable

from ..message import Request
from . import status as _status
from .context import Context
from .framer import unframe
from .method import ServiceMethod, serialize
from .response import GrpcResponse
from .status import GrpcStatusException

#: Where an unexpected failure goes when the caller did not name anywhere. A gRPC client reads only
#: the status code, so a failure needs a second channel to be diagnosable.
Reporter = Callable[[str, BaseException], None]


class ServiceDispatcher:
    """The services an application serves, and the one entry point that answers a call."""

    __slots__ = ("_resolver", "_report", "_services")

    def __init__(
        self,
        resolver: Callable[[type], object],
        report: Reporter | None = None,
    ) -> None:
        """
        :param resolver: Build a handler class -- an instance is ``resolver(SomeService)``. Throw
            if it cannot be built; the exception is reported as ``INTERNAL``.
        :param report: Where unexpected failures go. Defaults to a message on ``stderr``.
        """
        self._resolver = resolver
        self._report = report
        self._services: dict[str, dict[str, ServiceMethod]] = {}

    def service(self, service: str, handler: object | type) -> "ServiceDispatcher":
        """Register a service handler for one gRPC service name.

        ``handler`` may be an instance, or a class to resolve through the resolver given at
        construction. Registration inspects the handler's public methods, so a handler with no
        method of the right shape is rejected here rather than on the first call it receives.

        :param service: The gRPC service name, e.g. ``greeter.v1.Greeter`` -- the path's first
            segment, which is the ``.proto`` file's ``package`` plus ``service``.
        """
        instance = self._resolve(handler)
        methods = self._methods_of(instance, service)

        if not methods:
            raise ValueError(
                f"gRPC service handler {type(instance).__name__} has no RPC method: a method takes "
                "(Context, <a message class>) and returns a message"
            )

        self._services[service] = methods

        return self

    def services(self) -> list[str]:
        """The registered service names."""
        return list(self._services)

    def has(self, service: str) -> bool:
        """Whether a service name is registered."""
        return service in self._services

    def handle(self, request: Request) -> GrpcResponse:
        """Answer one call, returning the reply Volucer should send.

        This never raises: a gRPC client reads the outcome from the trailers, so every failure
        becomes a :class:`~volucer_worker.grpc.GrpcResponse` with a status rather than an exception
        that would abandon the call.
        """
        method = request.grpc_method()

        if method is None:
            # A gRPC content type on a path that is not `/service/method`. The server only routes
            # well-formed paths here, so this is a client that built the path wrong.
            return GrpcResponse.fail(
                _status.INVALID_ARGUMENT, "a gRPC call path must be /pkg.Service/Method"
            )

        service, called = method

        if service not in self._services:
            registered = ", ".join(self._services) if self._services else "none"
            return GrpcResponse.fail(
                _status.UNIMPLEMENTED,
                f"this application registered no gRPC service {service}; registered: {registered}",
            )

        rpc = self._services[service].get(called)

        if rpc is None:
            implemented = ", ".join(self._services[service])
            return GrpcResponse.fail(
                _status.UNIMPLEMENTED,
                f"method {called} is not implemented on gRPC service {service}; "
                f"implemented: {implemented}",
            )

        try:
            body = unframe(request.body)
            reply = rpc.invoke(Context.from_request(request), body)

            return GrpcResponse.message(serialize(reply))
        except GrpcStatusException as failure:
            return GrpcResponse.fail(failure.status, str(failure))
        except Exception as failure:  # noqa: BLE001 - handle() is the boundary and cannot raise
            # A failure the application could not describe. The detail goes to the log; the client
            # is told only that the call failed, because an exception message is as likely to hold
            # a connection string as an explanation.
            self._report_failure(f"gRPC {service}/{called} failed: {failure}", failure)

            return GrpcResponse.fail(
                _status.INTERNAL, "the application failed while serving this call"
            )

    def _resolve(self, handler: object | type) -> object:
        """Resolve a handler to an object."""
        if isinstance(handler, type):
            instance = self._resolver(handler)
            if not isinstance(instance, handler):
                raise RuntimeError(
                    f"the handler resolver returned {type(instance).__name__} for "
                    f"{handler.__name__}; it must return an instance of it"
                )
            return instance

        return handler

    @staticmethod
    def _methods_of(handler: object, service: str) -> dict[str, ServiceMethod]:
        """Collect a handler's RPC methods, keyed by the name a call path uses.

        ``service`` is passed so a method whose annotations cannot be resolved can fall back to the
        descriptor the application loaded -- see :meth:`ServiceMethod.from_method`.
        """
        methods: dict[str, ServiceMethod] = {}

        for name in dir(handler):
            rpc = ServiceMethod.from_method(handler, name, service)
            if rpc is not None:
                methods[name] = rpc

        return methods

    def _report_failure(self, message: str, failure: BaseException) -> None:
        """Report an unexpected failure, without letting the report become one.

        ``handle()`` must never raise -- a client reads the outcome from the trailers -- so a
        reporter that throws, or a closed stderr, cannot be allowed to escape from here. That is
        not hypothetical: the reporter is caller-supplied, and ``sys.stderr`` raises ``ValueError``
        once it is closed, which is exactly the state a shutting-down worker is in.
        """
        try:
            if self._report is not None:
                self._report(message, failure)
            else:
                import sys

                sys.stderr.write(f"{message}\n")
        except Exception:  # noqa: BLE001 - a broken reporter must not fail the call
            pass
