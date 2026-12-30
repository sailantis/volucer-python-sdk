"""The request and response objects a Python worker's handler sees.

These are the SDK's own types rather than a framework's, because the SDK must work with
every Python web stack and none of them owns the wire. :func:`volucer_worker.wsgi.environ`
turns a :class:`Request` into a WSGI environment; a framework adapter is that environment,
not these objects.
"""

from __future__ import annotations

import base64
import json
import re
from dataclasses import dataclass, field
from typing import Iterable
from urllib.parse import parse_qsl, unquote, urlsplit

#: Header names that may legitimately appear more than once on a response.
#:
#: ``Set-Cookie`` is the famous one, and it only matters in the response direction: a
#: request's repeated headers mean "joined with a comma", which is what HTTP says a
#: repeated field means. Collapsing two cookies into one would silently break a session.
_REPEATABLE = frozenset({"set-cookie"})


@dataclass(slots=True)
class Request:
    """One request, as it arrived on the channel.

    `headers` is a list of pairs rather than a dict, because the same name may arrive
    twice and the order is the client's. :meth:`header` is the ordered lookup, and
    :attr:`header_map` is the collapsed form a WSGI environment needs.
    """

    method: str = "GET"
    uri: str = "/"
    protocol: str = "HTTP/1.1"
    headers: list[tuple[str, str]] = field(default_factory=list)
    remote_addr: str = ""
    script_filename: str = ""
    https: bool = False
    body: bytes = b""
    #: The user volucer's ``basic_auth`` admitted, or an empty string.
    remote_user: str = ""
    #: The verified client certificate's subject DN, or an empty string.
    client_cert_subject: str = ""
    #: The verified client certificate's common name, or an empty string.
    client_cert_cn: str = ""

    def header(self, name: str) -> str | None:
        """The first value of a header, case-insensitively, or None."""
        lowered = name.lower()
        for key, value in self.headers:
            if key.lower() == lowered:
                return value
        return None

    @property
    def header_map(self) -> dict[str, str]:
        """Every header as a name → value map, repeated names joined with a comma.

        Repeated names are joined rather than overwritten, because that is what a repeated
        HTTP field means. `Set-Cookie` is the exception and it is a *response* header, so
        the response side keeps the pair list instead.
        """
        collapsed: dict[str, str] = {}
        for key, value in self.headers:
            if key in collapsed:
                collapsed[key] = f"{collapsed[key]}, {value}"
            else:
                collapsed[key] = value
        return collapsed

    @property
    def path(self) -> str:
        """The path, without the query string."""
        return self.uri.split("?", 1)[0]

    @property
    def query_string(self) -> str:
        """Everything after the first `?`, or an empty string."""
        _, _, query = self.uri.partition("?")
        return query

    @property
    def query(self) -> dict[str, str]:
        """The query string as a dict, later values winning."""
        return dict(parse_qsl(self.query_string, keep_blank_values=True))

    @property
    def content_type(self) -> str | None:
        return self.header("content-type")

    def cookies(self) -> dict[str, str]:
        """The cookies the client sent.

        A worker has no SAPI, so an application reading a session off a request needs this rather
        than a superglobal. A repeated name keeps the first value, which is what a CGI environment
        would have done.
        """
        header = self.header("cookie")
        if not header:
            return {}

        found: dict[str, str] = {}
        for pair in header.split(";"):
            name, separator, value = pair.partition("=")
            if not separator:
                continue
            name = unquote(name.strip())
            if not name or name in found:
                continue
            found[name] = unquote(value)
        return found

    def grpc_method(self) -> tuple[str, str] | None:
        """The gRPC ``(service, method)`` from ``/service/method``, or ``None`` if the path is not one.

        An absolute-form target (``http://host/pkg.Service/Method``) is reduced to its path first,
        because a proxy may forward one. Everything after the path is **kept**, deliberately: gRPC
        addresses a method by its path alone, so a query string is not part of a call, and
        ``/pkg.Service/Method?x=1`` is refused rather than silently tolerated -- the ``?`` is not a
        byte a protobuf identifier may contain, so the strict identifier rule already covers it.

        ``urlsplit`` rather than string surgery, because ``/foo?x=http://y/pkg.Service/Method``
        contains ``://`` in its *query* and a naive split would read the query as the path. That is
        also what the PHP SDK's ``parse_url(..., PHP_URL_PATH)`` does, so the two agree.

        A call path is exactly two segments, and both must be dot-separated protobuf identifiers --
        case-sensitive, ``[A-Za-z_][A-Za-z0-9_]*`` per part. The server only routes well-formed paths
        to a worker, so a failure here is a client that built the path wrong, and the dispatcher
        answers ``INVALID_ARGUMENT`` rather than guessing.
        """
        path = urlsplit(self.uri).path if "://" in self.uri else self.uri

        if not path.startswith("/"):
            return None

        service, separator, method = path[1:].partition("/")
        if not separator or not method or "/" in method:
            return None
        if not _is_proto_name(service) or not _is_proto_name(method):
            return None

        return service, method

    @property
    def is_grpc(self) -> bool:
        """Whether this request is a gRPC call.

        The media type decides, on both sides of the channel -- see
        `docs/worker-protocol.md`. A worker that serves both HTTP routes and gRPC services
        is the ordinary shape, so this is the question an adapter asks rather than
        something the loop decides for it.
        """
        media_type = (self.content_type or "").strip().lower()
        if not media_type.startswith("application/grpc"):
            return False
        rest = media_type.removeprefix("application/grpc")
        return rest == "" or rest[0] in ";+-"


_PROTO_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _is_proto_name(name: str) -> bool:
    """Whether a dot-separated name contains valid, case-sensitive protobuf identifiers."""
    if not name:
        return False
    return all(_PROTO_NAME.match(part) for part in name.split("."))


#: The three kinds of event a WebSocket connection produces.
#:
#: Named constants rather than bare strings, because an application branches on them and a typo in a
#: literal is a handler that silently never runs.
WS_OPEN = "open"
WS_MESSAGE = "message"
WS_CLOSE = "close"


@dataclass(slots=True)
class WebSocket:
    """One event on a WebSocket connection, as a Python handler sees it.

    A connection is **not** a process. The server owns the socket and parses RFC 6455 frames, so a
    thousand idle connections hold no Python process at all; a message arrives here as an ordinary
    request, occupies a worker for as long as the handler runs, and is released. That is the whole
    reason this object exists rather than a socket.

    ::

        def handle(sock: WebSocket, worker: Worker) -> str | None:
            if sock.event == WS_OPEN:
                sock.join("lobby")          # membership lives in the server's registry
                return None
            if sock.event == WS_MESSAGE:
                return sock.json()["text"]  # the return value becomes the reply frame
            return None                     # WS_CLOSE: free per-connection state

        worker.on_websocket(handle)
        worker.run(serve_page)
    """

    #: The site that owns this connection.
    site: str = ""
    #: This connection's id, as the server numbers it ? the value :meth:`send_to` takes.
    connection: int = 0
    #: The handshake's request target, exactly as the client sent it.
    uri: str = "/"
    #: One of :data:`WS_OPEN`, :data:`WS_MESSAGE`, :data:`WS_CLOSE`.
    event: str = WS_MESSAGE
    #: The message's bytes, or ``b""`` for an ``open`` or a ``close``.
    payload: bytes = b""
    #: Whether the message arrived as a binary frame.
    binary: bool = False
    #: The subprotocol that was negotiated, or ``None`` when the endpoint names none.
    protocol: str | None = None
    #: The client's headers, in the order it sent them.
    headers: list[tuple[str, str]] = field(default_factory=list)

    #: The call plane the helpers below reach the server over.
    _calls: object = None
    #: The user the server's ``basic_auth`` admitted the handshake for, or ``""``. The same on every
    #: event of the connection: the handshake is the only request the client sends.
    remote_user: str = ""
    #: The verified client certificate's subject DN, or ``""`` when the connection presented none.
    client_cert_subject: str = ""
    #: The verified client certificate's common name, or ``""`` when it has none.
    client_cert_cn: str = ""

    @property
    def text(self) -> str:
        """The payload decoded as UTF-8, with replacement rather than an exception.

        A text frame is *required* to be UTF-8 by the protocol, so the replacement only ever
        replaces something the server already validated ? but a handler that raises on a
        malformed message would take a connection down for a client's mistake, and this is the
        convenience accessor rather than the exact one. :attr:`payload` is always the bytes.
        """
        return self.payload.decode("utf-8", "replace")

    def json(self) -> object:
        """The payload decoded as JSON, or ``None`` when it is not JSON.

        ``None`` rather than an exception, for the reason :attr:`text` gives: an application that
        *requires* JSON should check and :meth:`close` with code ``1008``.
        """
        if not self.payload:
            return None
        try:
            return json.loads(self.payload)
        except (ValueError, UnicodeDecodeError):
            return None

    def header(self, name: str) -> str | None:
        """A header's value, case-insensitively, or ``None``."""
        lowered = name.lower()
        for key, value in self.headers:
            if key.lower() == lowered:
                return value
        return None

    def query(self) -> dict[str, str]:
        """The query string's parameters, decoded."""
        mark = self.uri.find("?")
        if mark < 0:
            return {}
        return dict(parse_qsl(self.uri[mark + 1 :], keep_blank_values=True))

    # ------------------------------------------------------------------ helpers

    def send(self, payload: bytes | str, binary: bool | None = None) -> None:
        """Send a message to **this** connection.

        ``binary`` defaults to the type the peer last sent, which makes a reply to a text message a
        text message without the handler saying so.
        """
        self.send_to(self.connection, payload, self.binary if binary is None else binary)

    def send_to(self, connection: int, payload: bytes | str, binary: bool = False) -> None:
        """Send a message to **another** connection, by id."""
        self._calls.call(  # type: ignore[attr-defined]
            "websocket.send",
            {
                "connection": connection,
                "data": _b64(payload),
                "binary": binary,
            },
        )

    def publish(
        self,
        channel: str,
        payload: bytes | str,
        binary: bool = False,
        except_: int | None = None,
    ) -> dict[str, object]:
        """Send a message to every connection in a channel.

        **One call, N sockets, no Python per recipient.** The answer names how many were reached and,
        in ``closed``, which could not keep up and are being disconnected with ``1011``.
        """
        params: dict[str, object] = {
            "channel": channel,
            "data": _b64(payload),
            "binary": binary,
        }
        if except_ is not None:
            params["except"] = except_
        return self._calls.call("websocket.publish", params)  # type: ignore[attr-defined]

    def join(self, channel: str) -> None:
        """Join a channel, so a :meth:`publish` reaches this connection.

        **Membership is the server's, not this object's**: a publish from *another* connection's
        handler ? or from a cron script over ``[rpc]`` ? has to see it, so the list lives in the
        connection registry.
        """
        self._calls.call(  # type: ignore[attr-defined]
            "websocket.join", {"connection": self.connection, "channel": channel}
        )

    def leave(self, channel: str) -> None:
        """Leave a channel."""
        self._calls.call(  # type: ignore[attr-defined]
            "websocket.leave", {"connection": self.connection, "channel": channel}
        )

    def channels(self) -> list[str]:
        """The channels this connection is in."""
        answer = self._calls.call(  # type: ignore[attr-defined]
            "websocket.channelsOf", {"connection": self.connection}
        )
        return list(answer["channels"])

    def close(self, code: int = 1000, reason: str = "") -> None:
        """Close this connection with a code.

        The four codes an application may send are ``1000`` (normal), ``1001`` (going away),
        ``1008`` (policy) and ``1011`` (internal). ``1005`` and ``1006`` may not be sent at all.
        """
        params: dict[str, object] = {"connection": self.connection, "code": code}
        if reason:
            params["reason"] = reason
        self._calls.call("websocket.close", params)  # type: ignore[attr-defined]


def _b64(payload: bytes | str) -> str:
    """Base64 of a payload, which is how a frame's bytes travel in a JSON parameter."""
    raw = payload.encode("utf-8") if isinstance(payload, str) else payload
    return base64.b64encode(raw).decode("ascii")


def _wire_pairs(value: object) -> list[tuple[str, str]]:
    """A ``[[name, value], ?]`` field as pairs, dropping anything malformed.

    A local copy of the rule the worker uses for its own request head, because this module must not
    import the worker: the worker imports it. A pair that is not two elements is dropped, which is
    what a malformed frame actually produces; a non-string member is cast rather than dropped.
    """
    if not isinstance(value, list):
        return []
    pairs: list[tuple[str, str]] = []
    for pair in value:
        if isinstance(pair, (list, tuple)) and len(pair) == 2:
            pairs.append((str(pair[0]), str(pair[1])))
    return pairs


def websocket_event(metadata: dict[str, object], body: bytes) -> WebSocket | None:
    """The :class:`WebSocket` a request head describes, or ``None`` for an ordinary request.

    One function so the wire spelling lives in one place: ``websocket.connection``, ``.kind``,
    ``.binary``, with the handshake's ``uri`` and ``headers`` taken from the request they arrived
    on.
    """
    event = metadata.get("websocket")
    if not isinstance(event, dict):
        return None

    kind = event.get("kind")
    return WebSocket(
        site=_header_value(metadata, "x-volucer-site") or "",
        connection=int(event.get("connection", 0)),
        uri=str(metadata.get("uri", "/")),
        event=str(kind) if kind is not None else WS_MESSAGE,
        payload=body,
        binary=event.get("binary") is True,
        protocol=_header_value(metadata, "sec-websocket-protocol"),
        headers=_wire_pairs(metadata.get("headers")),
        remote_user=str(metadata.get("remote_user", "")),
        client_cert_subject=_cert_field(metadata.get("client_cert"), "subject"),
        client_cert_cn=_cert_field(metadata.get("client_cert"), "cn"),
    )


def client_cert_field(metadata: dict[str, object], key: str) -> str:
    """One field of a request head's ``client_cert`` object, or ``""``."""
    return _cert_field(metadata.get("client_cert"), key)


def _cert_field(cert: object, key: str) -> str:
    """One field of the optional ``client_cert`` object in a request head, or ``""``."""
    if not isinstance(cert, dict):
        return ""
    value = cert.get(key)
    return value if isinstance(value, str) else ""


def _header_value(metadata: dict[str, object], name: str) -> str | None:
    """A header's value from a request head, case-insensitively."""
    lowered = name.lower()
    for key, value in _wire_pairs(metadata.get("headers")):
        if str(key).lower() == lowered:
            return str(value)
    return None


@dataclass(slots=True)
class Response:
    """A response the SDK will send.

    Header order is preserved as given, because the server relays it verbatim and two
    `Set-Cookie` headers are two cookies.
    """

    status: int = 200
    headers: list[tuple[str, str]] = field(default_factory=list)
    body: bytes = b""

    @classmethod
    def text(cls, body: str, status: int = 200) -> "Response":
        return cls(status, [("Content-Type", "text/plain; charset=utf-8")], body.encode())

    @classmethod
    def html(cls, body: str, status: int = 200) -> "Response":
        return cls(status, [("Content-Type", "text/html; charset=utf-8")], body.encode())

    @classmethod
    def json(cls, value: object, status: int = 200) -> "Response":
        import json

        return cls(
            status,
            [("Content-Type", "application/json")],
            json.dumps(value, separators=(",", ":")).encode(),
        )

    def with_header(self, name: str, value: str) -> "Response":
        self.headers.append((name, value))
        return self

    def with_status(self, status: int) -> "Response":
        self.status = status
        return self

    def with_body(self, body: bytes) -> "Response":
        self.body = body
        return self


@dataclass(slots=True)
class Job:
    """One unit of queued work, as a consumer sees it.

    A job is a separate exchange from a request rather than a flag on one, because the two
    differ in what an application may assume: a request handler is expected to reset what
    the last one left behind, and a consumer is expected to keep its connection pool and
    warm caches across jobs.
    """

    pipeline: str = ""
    id: str = ""
    task: str = ""
    headers: list[tuple[str, str]] = field(default_factory=list)
    attempts: int = 0
    body: bytes = b""


def iter_headers(headers: Iterable[tuple[str, str]]) -> Iterable[tuple[str, str]]:
    """Validate a header list from application code, dropping malformed pairs.

    A non-string name or value is *cast* rather than dropped, because a producer that wrote
    `3` as a header name meant `"3"`, and failing a whole response over it would be a worse
    answer than sending it.
    """
    for pair in headers:
        if len(pair) != 2:
            continue
        yield str(pair[0]), str(pair[1])
