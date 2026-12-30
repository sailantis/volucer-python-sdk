# Changelog

All notable changes to `volucer-worker` (the Python SDK) are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[semantic versioning](https://semver.org/spec/v2.0.0.html).

Versions are also tagged in git, and the tag is what publishes to PyPI — a change listed here as
unreleased is not installed by anyone until the tag exists.

## [Unreleased]

Nothing yet.

## [0.5.0] - 2026-12-30

Installed by `pip install volucer-worker` from this tag. A **minor** release: requests and
WebSocket events expose the authenticated user (`REMOTE_USER`) and the verified client
certificate from mutual TLS. A server without either sends nothing and nothing changes.

### Added

- `Request.remote_user`, and `REMOTE_USER` and `AUTH_TYPE` in the WSGI environment, for a request
  that volucer's `basic_auth` authenticated. A server without it sends nothing and nothing changes.
- `WebSocket.remote_user`, the same name on every event of an authenticated connection.
- `Request.client_cert_subject` and `Request.client_cert_cn`, read from the request head's
  `client_cert` object, and `SSL_CLIENT_VERIFY`, `SSL_CLIENT_S_DN` and `SSL_CLIENT_S_DN_CN` in the
  WSGI environment for a connection volucer verified with mutual TLS. A server without it sends
  nothing and nothing changes.
- `WebSocket.client_cert_subject` and `WebSocket.client_cert_cn`, the same on every event of a
  connection that presented a verified client certificate.

## [0.4.0] - 2026-12-09

Installed by `pip install volucer-worker` from this tag. A **minor** release: an
`attach` pool can now be deployed by handing its relay to a successor master, and the
supervisor no longer deletes a relay that is not its own.

### Added

- **Master hand-over for the `attach` supervisor.** `supervisor.serve()` publishes a `unix:` relay
  by binding a temporary name and atomically renaming it to the configured path. This lets a
  successor master take over while the predecessor continues serving; existing connections remain
  with the predecessor. At its next accept-loop wake, the predecessor detects the replacement and
  begins draining. On exit, it removes the path only if it still owns it, preserving the
  successor's socket. `SIGUSR2` requests the same drain. `SIGHUP` and `SIGUSR1` produce a line
  identifying the process that received them.

- **`boot_id`, and a `supervisor.boot_id()` that stamps it.** A master stamps a unix-millisecond
  timestamp before its first fork, and every child inherits it and reports it as `boot_id` in
  `HELLO_ACK`. `Worker.set_boot_id()` is what the supervisor uses; a worker with no master honestly
  reports `0`. The value is ordered rather than opaque on purpose: a pid changes on every recycle
  whether or not the code did, so a pool mid-hand-over is visible as two `boot_id`s, and
  `volucer workers restart` can tell "a new master answered" from "the same one did again".

### Fixed

- **The `attach` supervisor could delete a live relay, and could not be handed over.** `listen()`
  unlinked the configured path before binding, which deleted the socket a *running* predecessor was
  serving from, and `serve()`'s teardown unlinked it unconditionally, which deleted a *successor's*
  socket on a drained master's way out. Both are fixed by binding a temporary name and renaming it
  into place, and by removing the path only while it is still ours. `SIGUSR2` and `SIGUSR1` on a
  master are now handled too: the first drains, the second is answered rather than terminating a
  process whose access log volucer owns.

- **A handler whose annotations cannot be resolved now binds through the service descriptor.**
  `typing.get_type_hints` raises for a message class imported only under `TYPE_CHECKING`, and finds
  nothing for one whose module-level name was rebound away -- both read correctly to a type checker
  and neither was registrable. The dispatcher now falls back to the `ServiceDescriptor` the generated
  module registered, which needs protobuf and changes nothing for a handler whose annotations resolve.

## [0.3.0] - 2026-12-09

Installed by `pip install volucer-worker` from this tag. A **minor** release: gRPC
services over the worker protocol, and server-owned WebSockets.

### Added

- **gRPC service support.** `grpc.ServiceDispatcher` registers services by gRPC service name and
  handles calls. It removes request framing, parses the payload using the message class specified
  by the handler method's annotation, frames the reply, and maps failures to gRPC status codes.
  Handlers are classes with methods shaped `(ctx, request) -> reply`; they do not need to implement
  an interface or inherit from a `grpc_tools` stub. The dispatcher resolves handlers once during
  registration through a `resolver`, allowing framework integrations to provide their container.

  `grpc.Context` provides call metadata (client headers without the HTTP envelope), peer address,
  cookies, TLS state, and a values bag for wrappers. `grpc.GrpcStatusException` raises any of the
  17 gRPC status codes by name. The dispatcher returns `UNIMPLEMENTED` for unregistered services
  or methods, including the registered service or method names in its response, and
  `INVALID_ARGUMENT` when the body does not contain exactly one framed message.

- **`grpc.load()` loads `grpc_services.py`.** The SDK provides shared service-registration loading
  for framework integrations. If the file is absent, the dispatcher is returned unchanged. If it
  exists but does not define a callable, loading fails at startup.

- **`Worker.run_grpc()`** serves a gRPC dispatcher without registering page handlers. For workers
  serving both pages and gRPC, use `on_grpc()` with `run()`.

- **`Request.grpc_method()` and `Request.cookies()`.** `grpc_method()` validates a call path
  (`/pkg.Service/Method`, with two dot-separated protobuf identifiers) before removing query text.
  `cookies()` exposes cookie values to handlers; workers do not provide `$_COOKIE`.

- **gRPC examples:** `examples/grpc.proto`, `examples/serve_grpc.py`, and
  `examples/grpc_client.py` demonstrate generated `protoc` messages, a service implementation, and
  a client that reads the status from the gRPC trailers.

- **`tests/test_grpc_end_to_end.py`** sends a gRPC call to the server using a `protoc`-generated
  message and verifies that the status is returned in the trailers.

### Fixed

- **`GrpcResponse` is accepted as a handler return value.** `Worker.on_grpc()` now uses a gRPC
  response normalizer: `GrpcResponse` is returned unchanged, `bytes` and `str` are treated as the
  framed payload, and `None` represents a successful call with no message. Other return types are
  rejected with their type identified. `tests/test_grpc_wire.py` covers these cases through the
  worker loop.

- **gRPC failures use gRPC status responses.** Failures return `INTERNAL` in the trailers, with
  the reason omitted from the client response. HTTP requests continue to receive a 500 response.

- **gRPC calls are not dispatched to the HTTP handler.** If no gRPC handler is registered, the call
  returns `UNIMPLEMENTED`, even when an HTTP handler is configured.

- **Server-owned WebSockets.** `Worker.serve_websocket(handler)` serves sockets on `worker` and
  `attach` backends. `Worker.on_websocket(handler)` registers a handler for workers that serve both
  pages and sockets. Events provide a `WebSocket` with the connection ID, event type, and message.
  The `open` event also includes the handshake URI and headers for connection-time authentication.
  The handler's return value is sent as the reply frame; handler errors are reported without
  closing the connection.

  Volucer owns the socket and parses RFC 6455 frames, so idle connections do not use a worker slot.
  Each message is handled as an ordinary request. The handshake advertises the `websocket`
  capability so events are sent only to compatible workers.

  `send()`, `send_to()`, and `publish()` send messages to connections or channels. `join()`,
  `leave()`, and `channels()` manage channel membership. `close()` closes a connection with a code,
  and `connection_count` reports the number of connections. `publish()` reaches all channel members
  in one round trip; its `closed` result identifies slow clients disconnected with code `1011`.

- **`Rpc.websocket()` and `WebSocketClient`** allow cron jobs, queue consumers, and CLI tools to
  use the `websocket.*` namespace over `[rpc]` to target connections or channels without using a
  worker slot.

## [0.2.0] - 2026-11-16

Installed by `pip install volucer-worker` from this tag. A **minor** release: the wire protocol
gains a capability the server opts into, and nothing a worker application does changes.

### Added

- **A request body whose length was not declared is read to `LAST`.** The SDK now sets
  `stream_request_body` in its `HELLO_ACK`, which lets the server forward a body as the client
  produces it instead of buffering it first. The server only omits `body_len` from a `REQUEST` for
  a worker that advertised this, because an SDK that predates the field would read an absent
  length as `0` and take the first `BODY` frame for its own response — so an older worker is never
  sent a streamed body, and this cannot break one.

  `_read_body` therefore accepts `body_len: int | None`. `None` means streamed, with `LAST` the
  only end signal; an explicit `0` stays a correctly empty body, and the two are not folded
  together. A declared length is still authoritative, so a body that ends early is still refused.

  A handler never sees the difference: `request.body` is one `bytes` object either way. The
  saving is the server's, which no longer holds every concurrent upload in memory at once.

- **A note on where a job consumer lives.** `Worker.connect().consume(handler)` is a separate
  process started through `[jobs.pool]`; the attach supervisor that `Worker.run()` serves does not
  consume jobs. The README now says so, with the configuration that starts one.

### Fixed

- **The documented job outcomes were wrong.** `consume()` said `None` acknowledges, but the code
  acknowledges on any value that is not `False` and not a `str` — so a handler returning its own
  result is done with the job either way. The old wording sent an operator looking for a bug that
  was not there. The docstring and README table now match the code, which is what the protocol
  specification already said.

## [0.1.0] - 2026-10-23

First release: the worker protocol, the request/response exchange, the call plane, and the
attach supervisor.

[Unreleased]: https://github.com/sailantis/volucer-python-sdk/compare/v0.5.0...main
[0.5.0]: https://github.com/sailantis/volucer-python-sdk/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/sailantis/volucer-python-sdk/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/sailantis/volucer-python-sdk/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/sailantis/volucer-python-sdk/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sailantis/volucer-python-sdk/releases/tag/v0.1.0
