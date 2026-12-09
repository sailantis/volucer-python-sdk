"""What a gRPC handler is told about the call it is serving.

Volucer hands the worker the whole request -- headers, cookies, peer address, scheme -- because a
gRPC call arrives as an ordinary HTTP request whose body happens to be framed protobuf. There is no
separate metadata representation to translate: :meth:`Context.metadata` is the request's headers,
minus the ones that describe the HTTP body rather than the call.

Handlers may also stash values on it with :meth:`Context.with_value`, which is how a middleware-style
wrapper can carry something forward to the method it wraps.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..message import Request

#: Headers that describe the HTTP envelope, not the call. A gRPC client's metadata is everything
#: else it sent.
ENVELOPE_HEADERS = frozenset(
    {
        "content-type",
        "content-length",
        "te",
        "connection",
        "transfer-encoding",
        "host",
        "user-agent",
    }
)


class Context:
    """The call a handler is serving: its metadata, its peer, and anything a wrapper carried."""

    __slots__ = ("_request", "_values")

    def __init__(self, request: "Request", values: dict[str, Any] | None = None) -> None:
        self._request = request
        self._values = values if values is not None else {}

    @classmethod
    def from_request(cls, request: "Request") -> "Context":
        """Build the context for one call."""
        return cls(request)

    @property
    def metadata(self) -> dict[str, str]:
        """The call's metadata: every header the client sent except the HTTP envelope."""
        metadata: dict[str, str] = {}
        for name, value in self._request.headers:
            lowered = name.lower()
            if lowered in ENVELOPE_HEADERS:
                continue
            metadata[lowered] = value
        return metadata

    def metadata_value(self, name: str) -> str | None:
        """One metadata value by name, case-insensitively, or ``None``."""
        return self.metadata.get(name.lower())

    @property
    def peer_address(self) -> str:
        """The address the call came from."""
        return self._request.remote_addr

    @property
    def is_secure(self) -> bool:
        """Whether the call arrived over TLS."""
        return self._request.https

    @property
    def method(self) -> tuple[str, str] | None:
        """The service and method, as ``(service, method)``, or ``None`` if the path is not a call path."""
        return self._request.grpc_method()

    @property
    def cookies(self) -> dict[str, str]:
        """The cookies the client sent.

        A worker has no SAPI, so an application that reads a session off a gRPC call needs this
        rather than a superglobal. A repeated name keeps the first value, which is what a CGI
        environment would have done.
        """
        return self._request.cookies()

    def get_value(self, key: str, default: Any = None) -> Any:
        """A value carried forward by a wrapper, or ``default``."""
        return self._values.get(key, default)

    @property
    def values(self) -> dict[str, Any]:
        """All carried values."""
        return dict(self._values)

    def with_value(self, key: str, value: Any) -> "Context":
        """A copy of this context with one more value on it."""
        carried = dict(self._values)
        carried[key] = value
        context = Context(self._request)
        context._values = carried
        return context
