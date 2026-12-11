# ucr-ws-client

An async WebSocket client for [Tokio](https://tokio.rs) with automatic reconnection
(jittered exponential backoff) and ping/pong keep-alive, and an optional
[Actix](https://actix.rs) actor around it. It is the WebSocket foundation of the
Unfolded Circle Remote Two/3 core service (voice, dock and integration driver
connections).

| Crate                                         | Use it for                                              |
|-----------------------------------------------|---------------------------------------------------------|
| [`ucr-ws-client`](ucr-ws-client)              | Async applications: a `WsClient` handle with `async` requests, events as a stream or as handler callbacks. No Actix dependency |
| [`actix-ucr-ws-client`](actix-ucr-ws-client)  | Actix applications: the `GenericWebSocketClient` actor with `Connect`, `SendText`, ... messages. A thin wrapper around `ucr-ws-client` |

Both share the configuration, the handler trait, the TLS backends and everything
described below. This document names the requests of `WsClient`; the
[Actix messages](#actix-actor) map to them one to one.

## Usage

```toml
# Default: TLS with the platform's native library (OpenSSL on Linux)
ucr-ws-client = { git = "https://github.com/unfoldedcircle/actix-ws-client", tag = "vX.Y.Z" }

# rustls, certificates verified against the platform's trust store
ucr-ws-client = { git = "https://github.com/unfoldedcircle/actix-ws-client", tag = "vX.Y.Z", default-features = false, features = ["rustls-platform-verifier"] }

# The Actix actor: same features
actix-ucr-ws-client = { git = "https://github.com/unfoldedcircle/actix-ws-client", tag = "vX.Y.Z" }
```

### Async client with an event stream

```rust
use ucr_ws_client::{Error, WebSocketConfig, WsClient, WsEvent};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let config = WebSocketConfig::builder().build().unwrap();
    let (client, mut events) =
        WsClient::builder("my-client", "wss://example.com/ws", config)?.spawn_events();

    client.connect().await?;
    client.send_text("Hello!").await?;

    while let Some(event) = events.recv().await {
        match event {
            WsEvent::Text(text) => println!("received: {text}"),
            WsEvent::Closed(reason) => println!("closed: {reason:?}"), // reconnects per policy
            WsEvent::ReconnectExhausted => break,
            _ => {}
        }
    }
    client.stop().await;
    Ok(())
}
```

### Async client with a handler

The callbacks of a handler answer with actions, which the client executes right
after the callback: a request/reply protocol (e.g. an authentication handshake)
needs no handle of the client, and the handler stays a pure, unit-testable function
of its input.

```rust
use ucr_ws_client::{HandlerAction, WebSocketConfig, WebSocketMessageHandler, WsClient};

struct Auth {
    token: String,
}

impl WebSocketMessageHandler for Auth {
    fn on_connected(&mut self) -> Vec<HandlerAction> {
        vec![HandlerAction::SendText(format!(r#"{{"auth":"{}"}}"#, self.token))]
    }

    fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
        println!("received: {text}");
        Vec::new()
    }
}

let client = WsClient::builder("dock", url, config)?.spawn(Auth { token });
client.connect().await?;
```

### Actix actor

```rust
use actix::prelude::*;
use actix_ucr_ws_client::{Connect, GenericWebSocketClient, SendText, WebSocketConfig};

let client = GenericWebSocketClient::new("my-client", "wss://example.com/ws", config, MyHandler)?
    .start();

client.send(Connect).await.expect("mailbox error")?;
client.send(SendText::new("Hello!")).await.expect("mailbox error")?;
```

Runnable examples: [`echo_events.rs`](ucr-ws-client/examples/echo_events.rs),
[`echo_handler.rs`](ucr-ws-client/examples/echo_handler.rs) and, with the actor,
[`echo_client.rs`](actix-ucr-ws-client/examples/echo_client.rs).

## TLS

The TLS backend for `wss://` connections is selected with cargo features:

| Feature                    | Backend                                                                      |
|----------------------------|------------------------------------------------------------------------------|
| `native-tls` (default)     | The platform's TLS library: OpenSSL on Linux, Secure Transport on macOS, SChannel on Windows |
| `rustls-platform-verifier` | [rustls](https://github.com/rustls/rustls); server certificates are verified against the platform's trust store with [rustls-platform-verifier](https://github.com/rustls/rustls-platform-verifier) |

- With `rustls-platform-verifier` the application must install a rustls
  `CryptoProvider` at startup (e.g. `rustls::crypto::aws_lc_rs::default_provider().install_default()`);
  the crate does not choose one. Without a provider, connecting fails with `Error::Tls`.
- On Android, `rustls-platform-verifier` has to be initialized by the application
  (see its documentation), and `root_certificates` are not supported: pass a rustls
  configuration with `tls_connector` instead.
- Both backends support TLS 1.2 and TLS 1.3 (TLS 1.3 with `native-tls` as far as the
  platform library does).
- If both features are enabled (cargo feature unification), `native-tls` is used
  unless a rustls configuration is passed with `tls_connector`.
- With `default-features = false` and no TLS feature, only plain `ws://` connections
  are possible: a `wss://` URL is rejected when the client is created.
- `actix-ucr-ws-client` has the same two features and passes them on.

TLS options of `WebSocketConfig`, working with both backends:

- `root_certificates` / `add_root_certificate(Certificate::from_pem(..) | from_der(..))` —
  additional trusted roots on top of the system store: a private certificate authority,
  or the self-signed certificate of a server. Host name verification stays active. A
  PEM text may hold several certificates (a CA bundle file); all of them are trusted.
- `danger_accept_invalid_certs` — disables certificate **and** host name verification.
  Development and testing only.
- `tls_connector(TlsConnector::NativeTls(..) | TlsConnector::Rustls(..))` — a ready-made
  connector for full control (client certificates, protocol versions, custom
  verifier). Cannot be combined with the two options above.

## Public API

### `ucr-ws-client`

- `WsClient::builder(id, request, config)?` — start building a client; optionally
  chain `.url_provider(...)`. A request that can never be connected (a scheme other
  than `ws` / `wss`, no host, `wss` without a TLS backend) fails with
  `Error::InvalidRequest`. Finish with:
  - `.spawn_events()` — returns the `WsClient` handle and a `WsEvents` stream of
    `WsEvent`s: `Connected`, `Text`, `Binary`, `Closed(reason)`, `Disconnected`,
    `Error`, `ReconnectExhausted`.
  - `.spawn(handler)` — returns the handle; the client calls the
    `WebSocketMessageHandler`.
  - `.build(handler)` — returns the handle and the task of the client as a
    `WsDriver` future, for an application that wants to run it itself (see
    [Runtime](#runtime)).
- `WsClient` — the handle, cheap to clone. Requests: `connect()`, `disconnect()`
  (close, stop reconnecting), `close(code, reason)` (like `disconnect()`, with a close
  status code and reason), `close_and_reconnect(code, reason)` (close, then reconnect
  per policy), `reconnect()` (close, connect again at once with a fresh attempt
  counter), `stop()` (close, stop the client), `send_text(..)`, `send_binary(..)`,
  `is_connected()`.
- `WebSocketMessageHandler` — callback trait (`on_text`, `on_binary`, `on_connected`,
  `on_closed`, `on_disconnected`, `on_error`, `on_reconnect_exhausted`, `redact_trace`).
  All callbacks except `on_disconnected` and `redact_trace` return a
  `Vec<HandlerAction>` executed by the client right after the
  callback: `SendText`, `SendBinary`, `Disconnect` / `Close { code, reason, reconnect }`
  (terminal, or reconnect per policy) or `Reconnect` (fresh connection). This lets a
  handler disconnect on fatal messages, or stop reconnecting after a fatal error
  (`Disconnect` from `on_error` / `on_closed`). Send actions returned while the
  connection is no longer up are dropped with a warning.
- `WebSocketConfig` + builder, `Certificate`, `TlsConnector`.
- `Error` — `#[non_exhaustive]`; transport failures are classified as `Tls`,
  `Http { status }` (handshake rejected, e.g. 401), `Io { kind, message }` (refused,
  reset, unreachable) or the generic `WebSocket`. A client that stopped answers with
  `Stopped`.

**Requests are made when the method is called**, in the order of the calls — not
when the returned future is first polled. The future only waits for the result:
`client.send_text("a").await?` waits until the message is written to the socket,
`drop(client.send_text("a"))` sends without waiting. Requests of one task are
therefore executed in order, whether or not they are awaited.

**Event stream.** `WsEvents` implements `futures::Stream` and has an `async recv()`.
It holds at most 32 events: a client whose events are not taken stops reading from
its connection, which slows down the server instead of growing a queue. Connection
state events (`Connected`, `Closed`, ...) are never dropped and never held back.
Dropping the stream does not stop the client. An event stream cannot answer from a
callback like a handler does: use the `WsClient` handle.

### `actix-ucr-ws-client`

- `GenericWebSocketClient::<H>::new(id, request, config, handler)` — construct the
  actor; optionally chain `.with_url_provider(...)`; start it with `.start()`.
- <a name="actix-actor"></a>Messages, each passed on to the request of the same name:

  | Message                               | Request                              | Reply                  |
  |---------------------------------------|--------------------------------------|------------------------|
  | `Connect`                             | `connect()`                          | `Result<(), Error>`    |
  | `SendText` / `SendBinary`             | `send_text()` / `send_binary()`      | `Result<(), Error>`    |
  | `Disconnect`                          | `disconnect()`                       | `()`                   |
  | `Close::new(code, reason)`            | `close(code, reason)`                | `Result<(), Error>`    |
  | `Close::new(..).with_reconnect()`     | `close_and_reconnect(code, reason)`  | `Result<(), Error>`    |
  | `Reconnect`                           | `reconnect()`                        | `()`                   |
  | `Stop`                                | `stop()`, and stops the actor        | `()`                   |
  | `IsConnected`                         | `is_connected()`                     | `bool`                 |

  `addr.send(msg).await` waits for the reply, `addr.do_send(msg)` does not.
- The crate re-exports `WebSocketConfig`, `WebSocketMessageHandler`, `HandlerAction`,
  `Error` and the other shared types of `ucr-ws-client`.

The handler is called by the task of the client, on the thread of the actor. It has
no access to the actor context, as before.

## Runtime

The client runs on [Tokio](https://tokio.rs): it uses Tokio's network I/O, timers and
channels, and `tokio-tungstenite` for the WebSocket protocol. Any Tokio runtime
works — multi-threaded, current-thread, or the one of an Actix system.

`spawn` and `spawn_events` start the client with `tokio::spawn`. With `build`, the
application decides where the task runs:

```rust
let (client, driver) = WsClient::builder("my-client", url, config)?.build(handler);
tokio::task::spawn_local(driver); // or any other way to run a future on Tokio
```

## Lifecycle

The client runs for as long as a `WsClient` handle of it exists. With the actor, the
address returned by `start()` takes that role: a `Recipient` counts as an address, a
`WeakAddr` does not.

| What happens                         | Effect                                                         |
|--------------------------------------|----------------------------------------------------------------|
| `disconnect()` / `close()`           | Connection closed, no reconnect. The client keeps running and accepts a new `connect()` |
| `stop()`                             | Connection closed, client stopped. Other handles get `Error::Stopped`; other addresses of an actor get a closed mailbox |
| Last handle / address dropped        | Like `stop()`, without a reply                                 |

A client that is stopped closes its connection gracefully, in every state: the close
handshake is completed in the background, a running connection attempt or a pending
reconnect is cancelled, and `on_closed` / `on_disconnected` are called if it was
connected. `stop()` resolves once the connection is closed — await it for a clean
shutdown.

Keep the handle also for a client that only receives (`connect_on_start`): a client
without a handle stops right after it started. The `WsEvents` stream is not a
handle.

## Architecture: sans-IO core + thin driver

The crate is split into two layers ([sans-IO](https://sans-io.readthedocs.io/) pattern):

```
              Event                          Effect
 real world ─────────▶  core::Machine  ─────────────▶  driver executes I/O
 (timers,     (pure, sync,                 (spawn tasks, arm timers,
  tasks,       no I/O, no clock)            call handler callbacks)
  requests) ◀───────── returns Vec<Effect> ───────────
```

**`core`** is a pure, synchronous state machine. Its entire surface is
`Machine::on_event(&mut self, event, now) -> Vec<Effect>`. It owns no sockets, tasks,
timers or clock: time is injected per call, backoff jitter comes from an injectable
source. Every decision — connect now, retry in *D*, drop a stale frame, emit a
callback — is returned as data. This is what makes the historically buggy logic fully
unit-testable without a network, an async runtime, or sleeps.

**`driver`** is the Tokio task of a client, with no branching policy: one loop waits
for the requests of the `WsClient` handles, the connection attempt, the events of the
connection and the timers, wraps what happened as an `Event`, calls the machine, and
executes the returned effects. Handler callbacks run on this task.

**`actix-ucr-ws-client`** adds nothing to that: its actor owns a `WsClient` and
passes every message on to it.

### States

`Disconnected → Connecting → Connected → WaitingToReconnect (→ Connecting …)`

There is no dedicated `Closing` state: a graceful disconnect enqueues the Close frame
and hands the connection over to its task in a single transition. The task completes
the close handshake in the background (see [Closing a connection](#closing-a-connection)),
while the machine is `Disconnected` — or already connecting again — right away.

### Events (inputs)

`ConnectRequested`, `DisconnectRequested`, `CloseRequested{close, reconnect}`,
`ReconnectRequested`, `ConnectSucceeded{gen}`, `ConnectFailed{gen, error}`, `FrameReceived{gen, frame}`, `StreamEnded{gen, error}`,
`WriteFailed{gen, error}`, `KeepAliveTick{gen}`, `ReconnectTimerFired{gen}`.

### Effects (outputs)

`StartConnect{gen, timeout}`, `StartConnectionTask{gen}`,
`SendFrame{frame}`, `TearDownConnection{gen, mode}`, `ArmReconnectTimer{gen, delay}`,
`StartKeepAlive{gen, interval}`, `StopKeepAlive`, `Emit(callback)`,
`CompleteConnect{result}`.

## The generation mechanism

Every connection attempt gets a fresh, strictly increasing `generation: u64`. All
per-connection tasks and timers are tagged with it, and every event they produce
carries it back. The core ignores events from any generation but the current one.

This makes the entire class of "stale resource re-enters the client" bugs harmless
**by construction**: a late connect result, write failure, frame, end-of-stream or
timer tick from a dead connection is simply dropped.

## Connection I/O ownership

One detached **connection task** owns both halves of an established connection for its
entire lifetime. It talks to the driver over channels only.

- **Writing.** The driver holds only an `mpsc::Sender`; sending is a synchronous channel
  push (the driver never waits for the socket), ordering is FIFO. Send completions are delivered
  through per-message oneshot channels carried alongside the frame.
- **Reading.** Received frames are reported over a bounded channel, whose receiver
  the driver drops on teardown. A slow handler slows down reading instead of growing
  a queue, and so does an event stream nobody reads.
- **Teardown.** The core decides how a connection ends, the task carries it out on its
  own while the driver moves on, see the next section.

## Closing a connection

| Cause                                              | Teardown                                    |
|----------------------------------------------------|---------------------------------------------|
| `disconnect()` / `close()` / `reconnect()`, client stopped | Close handshake started by the client      |
| Close frame of the server                          | Close handshake started by the server       |
| Read or write error, keep-alive or write timeout   | Connection dropped at once                  |

**Close handshake started by the client.** Messages sent before are still written,
followed by the Close frame. The client then keeps reading — received messages are
discarded — until the server answered the Close frame and closed the connection.

**Close handshake started by the server.** The transport answers the Close frame with
the status of the server. Nothing else can be written anymore. The client keeps
reading until the server closed the connection.

Waiting for the server is limited by `close_timeout`: after that, the connection is
dropped. The wait happens in the background. The client is disconnected right away
(`on_closed` / `on_disconnected` are called, sending fails with `NotConnected`), and a
reconnect is not delayed by a server that is slow to close.

`disconnect()` and `close()` resolve once the connection is closed. Await them for a clean
shutdown before the process exits; drop the future to not wait.

**Connection dropped at once.** A broken connection is not closed gracefully: there is
nobody to complete a handshake with (RFC 6455 §7.1.7 "Fail the WebSocket Connection").

Whenever a connection ends, the messages that are not written yet fail with
`Error::NotConnected` — a `send_text()` / `send_binary()` never stays pending on a
connection that is gone.

## Connecting

A connection attempt is limited by `connect_timeout`, which covers name resolution,
the TCP connection, TLS, the WebSocket handshake and redirects.

- **Several addresses.** If the host name resolves to more than one address, the
  addresses are raced ("happy eyeballs", RFC 8305): the next address is tried as soon
  as the previous one failed, or after 250 ms while it is still pending. An address
  that does not answer — typically IPv6 without a working route — costs 250 ms instead
  of the whole attempt.
- **`TCP_NODELAY`** is set by default (`tcp_nodelay`): every message is sent at once
  instead of waiting for the acknowledgement of the previous one.
- **Handshake key.** Every attempt uses a new `Sec-WebSocket-Key` (RFC 6455 §4.1).

## Reconnection & backoff

- Delay for retry *n* (1-based): `initial_backoff * backoff_factor^(n-1)`, capped at
  `max_backoff`, then reduced by up to 20% jitter (`delay * (1.0 - j * 0.2)`,
  `j ∈ [0, 1)` from `fastrand`).
- The attempt counter resets only after a connection stayed up for at least
  `min_stable_uptime` — a flapping link keeps growing its backoff instead of hammering
  the server.
- A user-initiated `connect()` or `reconnect()` starts a fresh backoff sequence.
- `connect()` resolves with the result of the connection attempt: `Ok` once connected
  (at once if the client is connected already), the error of a failed attempt, or
  `Error::StateChanged` if the attempt was cancelled by a disconnect. A request while
  an attempt is running joins that attempt — also the one of `connect_on_start`.
- `reconnect()` connects again at once, in every state: it closes an established
  connection, skips a pending backoff delay, and replaces a running connection
  attempt (the URL provider is asked again). Use it after an address change, or when
  the network came back.
- `disconnect()` during `WaitingToReconnect` cancels the timer; a racing timer tick is
  ignored by the core.
- **Attempt cap:** with `max_reconnect_attempts = Some(n)`, exactly `n` consecutive
  reconnection attempts are made; when the `n`-th fails, the client stops, calls
  `on_reconnect_exhausted` once and goes `Disconnected`. Default is unlimited.
- **Per-attempt URL refresh:** an optional `url_provider(FnMut() -> Option<String>)`
  hook is polled before every attempt. `Some(url)` swaps the request URL (headers
  preserved), `None` keeps the current one, an invalid URL fails the attempt with
  `InvalidRequest` and follows the normal retry policy. Consumers with their own
  DNS/IP caching use this to refresh the target between attempts.

## Keep-alive

Single interval timer, evaluated on the tick (no second monitor timer, no moving
reference instant): if the previous ping is unanswered, the missed counter
increments; at `max_missed_pongs` the connection is dropped **without** a Close
handshake (RFC 6455 §7.1.7 "Fail the WebSocket Connection") and reconnection starts.
The detection budget is exactly `max_missed_pongs * ping_interval` after the first
unanswered ping. A ping counts as answered when **any** frame is received after it,
not only its pong: a peer that keeps sending data is alive. Server pings are answered
by the transport with a matching pong.

**A server that does not read.** The keep-alive notices a server that sends nothing
anymore. It does not notice a server that keeps sending but stopped reading: every
received frame counts as a sign of life, while the messages of the client pile up in
the send queue. The same holds for every stalled connection of a client with
`ping_enabled(false)`. Set `write_timeout` for these cases: if one message is not
written to the socket within that time, the connection is dropped with
`Error::WriteTimeout` and the client reconnects. It is off by default, because the
right value depends on the largest message and the slowest connection of the
application.

**After a system suspend.** The timers of the client do not run while the system
sleeps, and they do not catch up afterwards. A connection that died during the sleep
is detected two to three ping intervals after the system woke up — 60 to 90 seconds
with the defaults. An application that knows when the system resumes should call
`reconnect()` then: it replaces the connection, or a connection attempt that is
running, at once.

For servers with an application-level heartbeat, set `ping_enabled(false)`: no ping
frames are sent and no keep-alive timer runs. The consumer then sends its own
heartbeat messages and requests `HandlerAction::Reconnect` (or calls `reconnect()`) when
the server stops answering.

## Send queue

`send_text()` / `send_binary()` resolve with `Ok` once the message is written to the socket.
That is not a delivery guarantee: a message can still be lost if the connection
breaks before the server read it.

Messages are queued while the socket cannot take them as fast as they are sent. By
default the queue is unbounded. With `max_send_queue(n)`, at most `n` messages wait in
the queue; a further `send_text()` / `send_binary()` fails immediately with
`Error::SendQueueFull` (a handler action is dropped with a warning). Keep-alive pings
do not use the queue: they are written before the messages that wait in it, so a
backlog does not delay them. A close frame is never rejected.

## Logging

The crate logs with the [`log`](https://docs.rs/log) crate, every line prefixed with
the client id. Connection state changes are logged at info level, details at debug
and trace level.

**Message tracing.** `msg_tracing_in` / `msg_tracing_out` log every received / sent
text message at debug level. To keep secrets out of the log, implement
`WebSocketMessageHandler::redact_trace(direction, text)`: return the text to log, a
redacted copy, or `None` to skip the message. Only the log output is affected. A sent
message is logged when it is queued, with the time since the previous one; it is also
logged if it cannot be written afterwards.

**What is never logged.** Message tracing is the only place where message contents
are logged. Every other line, at every level, shows the size of a message instead.
URLs are logged without user info, query and fragment, where a password or token can
be passed; the same holds for the URL in an error text. Request headers are not
logged.

The WebSocket library below, `tungstenite`, logs the messages it reads at trace level
under its own log target. Keep that target above trace level if message contents must
stay out of the log.

## Callback contract

`on_connected` / `on_disconnected` are **edge-triggered and balanced**: `on_connected`
fires exactly once per established connection, `on_disconnected` exactly once when
that connection ends — never duplicated, never unpaired. A failed connect
attempt emits `on_error`, not `on_disconnected`. `send_text()` / `send_binary()` while not
connected fail immediately with `Error::NotConnected`.

## Close status code and reason

**Sending.** `disconnect()` closes with status 1000 (normal closure) and no reason.
`close(code, reason)` and `HandlerAction::Close { code, reason }` close
with a specific status, e.g. 1003 (unsupported data), 1008 (policy violation) or an
application code 4000–4999. Both stop reconnecting, like `disconnect()` — unless
`close_and_reconnect(code, reason)` / `reconnect: true` is used: then the client reconnects
according to the reconnect policy, as if the connection had been lost (backoff,
flapping protection, attempt cap). That is the way to give up on a broken session
without hammering the server; `reconnect()` in contrast reconnects immediately with a
fresh attempt counter. A status that
must not be sent (RFC 6455 §7.4, e.g. 1005, 1006) or a reason longer than 123 bytes is
rejected: the request returns `Error::InvalidRequest` and leaves the connection
untouched; the handler action logs a warning and closes with 1000.

**Receiving.** `on_closed(&DisconnectReason)` is called once per ended connection,
directly before `on_disconnected`:

| `DisconnectReason`                | Cause                                                    |
|-----------------------------------|----------------------------------------------------------|
| `ClosedByServer { code, reason }` | Close frame of the server (`code` is `None` without a status) |
| `ClosedLocally`                   | `disconnect()` / `close()` / `reconnect()`, or the client stopped |
| `KeepAliveTimeout`                | The server stopped answering pings                       |
| `Error(error)`                    | Read or write failure: network error (`Error::Io` with its kind), TLS error, protocol violation. `on_error` is called before |
| `StreamEnded`                     | The server closed the connection without a close frame: process ended, device restarted. No `on_error` |

The transport validates the close frame of the server: a status code that must not
be sent in a close frame (RFC 6455 §7.4) is reported as 1002 (protocol error), not as
the code the server sent.

The reconnect policy does not depend on the reason: after a server close the client
reconnects as before. A consumer that must not reconnect after a specific status
(e.g. an application code for "access revoked") returns `HandlerAction::Disconnect`
from `on_closed`, which cancels the reconnect that is already scheduled.

## Errors that will not go away

The client retries after every failure, whatever its cause: a refused connection, a
timeout, but also an HTTP 401 or a rejected certificate. It cannot know which errors
are permanent for an application. The handler decides: `on_error` gets the error of
every failed connection attempt and of a lost connection, and returns
`HandlerAction::Disconnect` to stop.

```rust
fn on_error(&mut self, error: &Error) -> Vec<HandlerAction> {
    match error {
        // Rejected credentials or certificate: retrying is pointless.
        Error::Http { status: 401 | 403 } | Error::Tls(_) => vec![HandlerAction::Disconnect],
        _ => Vec::new(),
    }
}
```

After the attempt cap is reached, `on_reconnect_exhausted` can start a new sequence
with `HandlerAction::Reconnect`.

## Configuration

| Knob                | Default | Meaning                                           |
|---------------------|---------|---------------------------------------------------|
| `ping_enabled`      | true    | Send keep-alive ping frames                       |
| `ping_interval`     | 30 s    | Keep-alive ping interval                          |
| `max_missed_pongs`  | 2       | Consecutive unanswered pings before reconnecting  |
| `connect_timeout`   | 10 s    | Per-attempt connect timeout (including redirects) |
| `close_timeout`     | 5 s     | How long a closing connection waits for the server |
| `write_timeout`     | None    | How long writing one message may take (`None` = unlimited) |
| `tcp_nodelay`       | true    | Disable Nagle's algorithm: send every message at once |
| `max_redirects`     | 5       | HTTP redirects followed on connect                |
| `connect_on_start`  | false   | Connect as soon as the client starts              |
| `initial_backoff`   | 500 ms  | First retry delay                                 |
| `max_backoff`       | 30 s    | Backoff cap                                       |
| `backoff_factor`    | 2.0     | Backoff growth factor (>= 1.0)                    |
| `min_stable_uptime` | 30 s    | Uptime required before the retry counter resets   |
| `max_reconnect_attempts` | None | Reconnect attempt cap (`None` = unlimited, `Some(0)` = never reconnect) |
| `max_message_size`  | None    | Inbound message size limit (`None` = transport default, 64 MiB) |
| `max_frame_size`    | None    | Inbound frame size limit (`None` = transport default, 16 MiB) |
| `danger_accept_invalid_certs` | false | **Danger:** accept invalid TLS certs & hostnames on `wss://` (dev/test only) |
| `root_certificates` | empty   | Additional trusted root certificates for `wss://` |
| `tls_connector`     | None    | Ready-made TLS connector (replaces the two options above) |
| `max_send_queue`    | None    | Limit of messages waiting to be written (`None` = unlimited) |
| `msg_tracing_in`    | false   | Log received text messages at debug level         |
| `msg_tracing_out`   | false   | Log sent text messages at debug level (with ms since previous send) |

The former `pong_timeout` knob was removed: with tick-based keep-alive it had no
effect.

The builder rejects values that cannot work, instead of a client that spins or never
connects:

- `backoff_factor` below 1.0, `initial_backoff` below 1 ms, `max_backoff` below
  `initial_backoff`
- zero `connect_timeout`, `write_timeout`, `ping_interval`, `max_missed_pongs` or
  `max_send_queue`
- zero `max_message_size` or `max_frame_size`, and a `max_frame_size` above
  `max_message_size`

### Memory limits

The defaults do not limit memory tightly. On a device with little memory, set limits
that fit the application:

- **Inbound.** A single message can take up to `max_message_size` (default 64 MiB),
  a text message twice that for a moment. A larger message drops the connection.
  Received messages do not pile up: a slow handler or a slow reader of the event
  stream slows down reading.
- **Outbound.** `max_send_queue` is unlimited by default. The queue grows while the
  application sends faster than the socket takes the data, and is dropped with its
  connection. The limit counts messages, not bytes.

The `Location` of a redirect may be an absolute URL (`ws`, `wss`, `http` or `https`,
in any case) or a reference relative to the current URL: `//host/path`, `/path`,
`other`, `../other`, `?query`.

- A redirect from `wss://` to a plain text target (`ws://`, `http://`) is refused and
  fails the connection attempt.
- On a redirect to another origin — another scheme, host or port — only `Origin`,
  `User-Agent`, `Sec-WebSocket-Protocol` and `Sec-WebSocket-Extensions` are forwarded.
  Every other header of the request may be a credential (`Authorization`, `Cookie`,
  an API key header) and is dropped.
- `max_redirects(0)` does not follow redirects at all.

## Testing

| Layer             | Location                                  | Covers                                                                                                             |
|-------------------|-------------------------------------------|--------------------------------------------------------------------------------------------------------------------|
| Pure unit tests   | `ucr-ws-client/src/core/*`                | All state transitions, generation filtering, keep-alive budget, backoff math, flapping protection, callback balance; invariants over random event sequences |
| Connection task   | `ucr-ws-client/src/net/connection.rs`     | Teardown of a connection against mock transport halves: abort, close handshake, close timeout, stalled socket      |
| Driver            | `ucr-ws-client/src/driver.rs`             | Effect wiring against a mock `Transport` (no TCP): reconnect, disconnect during reconnect, write-failure recovery, close frame, client lifecycle, event stream |
| Connecting        | `ucr-ws-client/src/net/tcp.rs`, `transport.rs` | Racing the addresses of a host with scripted addresses and a paused clock; redirects, header forwarding, URL validation |
| End-to-end        | `ucr-ws-client/tests/e2e.rs`              | Real local server through the async API: event stream, handler, shared handle                                      |
| End-to-end TLS    | `ucr-ws-client/tests/tls.rs`              | Real local `wss://` server with a private CA: rejection of an untrusted certificate, trusted roots, disabled verification, ready-made connectors |
| End-to-end, actor | `actix-ucr-ws-client/tests/e2e.rs`        | Real local server through the actor: echo roundtrip, close handshake, ping/pong, HTTP redirect, unreachable host, actor lifecycle |

Run with `cargo test`. The TLS tests run against the backend the crates are built with:

```sh
cargo test                                                                # native-tls
cargo test --no-default-features --features rustls-platform-verifier      # rustls
cargo test --no-default-features                                          # no TLS
```

## Contributing

Please read [CONTRIBUTING.md](CONTRIBUTING.md) for details on how to contribute and submit pull requests to us.

## Versioning

We use [SemVer](http://semver.org/) for versioning. For the versions available, see the
[tags on this repository](https://github.com/unfoldedcircle/actix-ws-client/tags).

The major changes found in each new release are listed in the [changelog](./CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
