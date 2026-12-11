# actix-ucr-ws-client

An [Actix](https://actix.rs) actor for the [`ucr-ws-client`](../ucr-ws-client) WebSocket
client: automatic reconnection (jittered exponential backoff) and ping/pong
keep-alive, driven with Actix messages.

The actor is a thin wrapper: it owns a `WsClient` and passes every message on to it.
Configuration, the handler trait, TLS backends, reconnection and keep-alive are those
of `ucr-ws-client` and described in the [main README](../README.md). An application
without Actix uses `ucr-ws-client` directly.

## Usage

```toml
# Default: TLS with the platform's native library (OpenSSL on Linux)
actix-ucr-ws-client = { git = "https://github.com/unfoldedcircle/actix-ws-client", tag = "vX.Y.Z" }

# rustls, certificates verified against the platform's trust store
actix-ucr-ws-client = { git = "https://github.com/unfoldedcircle/actix-ws-client", tag = "vX.Y.Z", default-features = false, features = ["rustls-platform-verifier"] }
```

```rust
use actix::prelude::*;
use actix_ucr_ws_client::{
    Connect, GenericWebSocketClient, HandlerAction, SendText, WebSocketConfig,
    WebSocketMessageHandler,
};

struct MyHandler;

impl WebSocketMessageHandler for MyHandler {
    fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
        println!("Received text: {text}");
        Vec::new()
    }
}

#[actix_rt::main]
async fn main() {
    let config = WebSocketConfig::builder().build().unwrap();
    let client = GenericWebSocketClient::new("my-client", "ws://127.0.0.1:8080", config, MyHandler)
        .unwrap()
        .start();

    client.send(Connect).await.unwrap().unwrap();
    client.send(SendText::new("Hello!")).await.unwrap().unwrap();
}
```

See [`examples/echo_client.rs`](examples/echo_client.rs) for a runnable client:

```sh
cargo run -p actix-ucr-ws-client --example echo_client
```

## Messages

| Message                           | Effect                                                             |
|-----------------------------------|--------------------------------------------------------------------|
| `Connect`                         | Connect; resolves with the result of the connection attempt        |
| `SendText` / `SendBinary`         | Send a message; resolves once it is written to the socket          |
| `Disconnect`                      | Close the connection, stop reconnecting                            |
| `Close::new(code, reason)`        | Like `Disconnect`, with a close status code and reason             |
| `Close::new(..).with_reconnect()` | Close, then reconnect according to the reconnect policy            |
| `Reconnect`                       | Close, connect again at once with a fresh attempt counter          |
| `Stop`                            | Close the connection and stop the actor                            |
| `IsConnected`                     | Whether the client is connected                                    |

The address returned by `start()` is the handle of the client: the client runs for as
long as an address or a `Recipient` of it exists. When the last one is dropped, the
client closes its connection gracefully and stops.

## License

Licensed under either of [Apache License, Version 2.0](../LICENSE-APACHE) or
[MIT license](../LICENSE-MIT) at your option.
