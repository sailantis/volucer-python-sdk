"""One RPC method of a registered service, bound to its handler.

A method qualifies when its signature is ``(ctx, request) -> reply`` with ``request`` and ``reply``
both message classes. A message class is one that can be built with no arguments and round-trips
through ``ParseFromString()`` / ``SerializeToString()`` -- exactly what a ``protoc``-generated class
is. The SDK does **not** require ``protobuf`` to be installed: it detects the shape, so an
application without one simply has no RPC methods to register rather than a fatal error.

That duck-typed test is also what lets the suite run with no dependencies, which is the SDK's own
rule -- the same reason the PHP SDK's ``ServiceMethod`` tests a shape instead of a base class.

Parsing the input and serialising the output happen here so a handler never touches the wire format
or the framing.
"""

from __future__ import annotations

import inspect
import typing
from typing import Any, Callable

from .framer import frame
from .status import GrpcStatusException

#: How many parameters an RPC method takes: the context, and the request message.
ARITY = 2


class ServiceMethod:
    """A handler method bound to the message classes it takes and returns."""

    __slots__ = ("_handler", "_func", "_name", "_request", "_reply")

    def __init__(
        self,
        handler: object,
        func: Callable[..., Any],
        name: str,
        request_class: type,
        reply_class: type,
    ) -> None:
        self._handler = handler
        self._func = func
        self._name = name
        self._request = request_class
        self._reply = reply_class

    @property
    def name(self) -> str:
        return self._name

    @property
    def request_class(self) -> type:
        return self._request

    @property
    def reply_class(self) -> type:
        return self._reply

    def invoke(self, ctx: object, body: bytes) -> object:
        """Parse the request message, call the handler, and return the reply message.

        ``body`` is the already-unframed request bytes. An empty body means "the default
        message": a method whose request has no fields set is sent as a zero-length message, not a
        missing one.
        """
        message = self._request()
        if body:
            try:
                message.ParseFromString(body)
            except Exception as error:  # noqa: BLE001 - any parse failure is the client's fault
                raise GrpcStatusException.invalid_argument(
                    f"the request could not be parsed as {self._request.__name__}: {error}"
                ) from error

        reply = self._func(ctx, message)

        if not isinstance(reply, self._reply):
            raise GrpcStatusException.internal(
                f"{self._name}() must return {self._reply.__name__}, "
                f"but returned {type(reply).__name__}"
            )

        return reply

    @classmethod
    def from_method(
        cls, handler: object, name: str, service: str | None = None
    ) -> "ServiceMethod | None":
        """Bind one bound method, or return ``None`` if it is not an RPC method.

        An attribute that is not callable, is private, or whose annotations cannot be read is not an
        RPC method -- the same treatment any other unsuitable signature gets.

        **Annotations first, the descriptor second.** Annotations are what a type checker and an IDE
        read, and resolving them needs no protobuf runtime. But they are not always available: a
        ``TYPE_CHECKING``-only import raises at resolution, and a name imported and then rebound simply
        is not there. When annotations fail *and* ``service`` names a service the descriptor pool
        knows, the schema is taken from the ``.proto`` the application already loaded -- the same
        source Ruby's dispatcher has no alternative to using. That is a repair rather than a second
        design: nothing changes for a handler whose annotations resolve.
        """
        if name.startswith("_"):
            return None

        try:
            func = getattr(handler, name)
        except Exception:  # noqa: BLE001 - a property that raises is not a method
            return None

        if not callable(func):
            return None

        try:
            parameters = list(inspect.signature(func).parameters.values())
        except Exception:  # noqa: BLE001 - a signature that will not inspect is not a method
            return None

        if len(parameters) != ARITY:
            return None

        bound = _from_annotations(handler, func, name, parameters[1].name)

        if bound is not None:
            return bound

        return _from_descriptor(handler, func, name, service, parameters[1].name)


def _from_annotations(
    handler: object, func: Callable[..., Any], name: str, request_parameter: str
) -> "ServiceMethod | None":
    """Bind through type hints, or return ``None`` if they cannot be read."""
    try:
        hints = typing.get_type_hints(func)
    except Exception:  # noqa: BLE001 - an unresolvable annotation is what the descriptor is for
        return None

    request_class = hints.get(request_parameter)
    reply_class = hints.get("return")

    if not _is_message_class(request_class) or not _is_message_class(reply_class):
        return None

    return ServiceMethod(handler, func, name, request_class, reply_class)


def _from_descriptor(
    handler: object,
    func: Callable[..., Any],
    name: str,
    service: str | None,
    request_parameter: str,
) -> "ServiceMethod | None":
    """Bind through the service descriptor, when the annotations were not enough.

    Returns ``None`` rather than raising when protobuf is absent or the service is unknown, so a
    project that ships no codec keeps working exactly as it did: it simply has no RPC methods to
    register.
    """
    if service is None:
        return None

    try:
        from google.protobuf import descriptor_pool, message_factory

        descriptor = descriptor_pool.Default().FindServiceByName(service)
    except Exception:  # noqa: BLE001 - no protobuf, or no such service: not an RPC method
        return None

    method = descriptor.methods_by_name.get(name)

    if method is None:
        return None

    try:
        request_class = message_factory.GetMessageClass(method.input_type)
        reply_class = message_factory.GetMessageClass(method.output_type)
    except Exception:  # noqa: BLE001 - a descriptor with no loaded message class is not bindable
        return None

    return ServiceMethod(handler, func, name, request_class, reply_class)


def _is_message_class(candidate: Any) -> bool:
    """Whether a value is the shape of a protobuf message class.

    Deliberately structural rather than ``issubclass(candidate, google.protobuf.Message)``: a
    handler does not have to use protobuf, and requiring it would make the SDK depend on a runtime
    it only needs two methods from. Any class that can be built empty and round-trips through those
    two methods is a message.
    """
    if not isinstance(candidate, type):
        return False

    for method in ("ParseFromString", "SerializeToString"):
        if not callable(getattr(candidate, method, None)):
            return False

    try:
        signature = inspect.signature(candidate)
    except (TypeError, ValueError):
        return True

    return all(
        parameter.default is not inspect.Parameter.empty
        or parameter.kind
        in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        for parameter in signature.parameters.values()
    )


def serialize(reply: object) -> bytes:
    """Serialise a reply message, framed for the client.

    ``SerializeToString()`` belongs to the message class rather than to the SDK, so a reply is
    checked for it rather than assumed to have it -- the same reason parsing is duck-typed.
    """
    serializer = getattr(reply, "SerializeToString", None)
    if not callable(serializer):
        raise GrpcStatusException.internal(
            f"a gRPC handler returned {type(reply).__name__}, which cannot be serialised; the reply "
            "must be a message class with a SerializeToString() method"
        )

    try:
        bytes_ = serializer()
    except Exception as error:  # noqa: BLE001 - a message that will not serialise is INTERNAL
        raise GrpcStatusException.internal(
            f"{type(reply).__name__}.SerializeToString() raised: {error}"
        ) from error

    if not isinstance(bytes_, (bytes, bytearray, memoryview)):
        raise GrpcStatusException.internal(
            f"{type(reply).__name__}.SerializeToString() did not return bytes"
        )

    return frame(bytes(bytes_))
