# Changelog

All notable changes to `volucer-worker` (the Python SDK) are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[semantic versioning](https://semver.org/spec/v2.0.0.html).

Versions are also tagged in git, and the tag is what publishes to PyPI — a change listed here as
unreleased is not installed by anyone until the tag exists.

## [Unreleased]

### Added

- **Server-owned WebSockets.** `Worker.serve_websocket(handler)` serves sockets on `worker` and
  `attach` backends; `Worker.on_websocket(handler)` registers the handler so a worker can serve pages
  and sockets. Events provide a `WebSocket` with the connection ID, event type, message, and handshake
  URI and headers on `open`, allowing authentication at connection time. The return value sends the
  reply frame; handler errors are reported without closing the connection.

  Volucer owns the socket and parses RFC 6455 frames, so idle connections use no worker slot. Each
  message is handled as an ordinary request, and the handshake advertises the `websocket` capability
  so only compatible workers receive events.

  `send()`, `send_to()`, and `publish()` send to connections or channels; `join()`, `leave()`, and
  `channels()` manage membership. `close()` closes with a code, and `connection_count` reports the
  count. `publish()` reaches all channel members in one round trip; its `closed` result identifies slow
  clients disconnected with `1011`.

- **`Rpc.websocket()` and `WebSocketClient`** let cron jobs, queue consumers, and CLI tools use the
  same `websocket.*` namespace over `[rpc]`, targeting connections or channels without a worker slot.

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

[Unreleased]: https://github.com/sailantis/volucer-python-sdk/compare/v0.2.0...main
[0.2.0]: https://github.com/sailantis/volucer-python-sdk/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sailantis/volucer-python-sdk/releases/tag/v0.1.0
