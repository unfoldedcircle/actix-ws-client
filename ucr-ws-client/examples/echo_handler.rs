//! Echo client with a message handler.
//!
//! The handler answers from its callbacks: it greets the server on every new
//! connection, without a handle of the client.
//!
//! Start any WebSocket echo server, e.g. `websocat -s 8080`, then:
//!
//! ```sh
//! cargo run -p ucr-ws-client --example echo_handler
//! # or with a custom endpoint and debug logging:
//! WS_URL=wss://echo.websocket.org RUST_LOG=debug cargo run -p ucr-ws-client --example echo_handler
//! ```

use bytes::Bytes;
use env_logger::Env;
use std::time::Duration;
use ucr_ws_client::{Error, HandlerAction, WebSocketConfig, WebSocketMessageHandler, WsClient};

struct EchoHandler {
    received: u32,
}

impl WebSocketMessageHandler for EchoHandler {
    fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
        self.received += 1;
        println!("[echo #{}] {text}", self.received);
        Vec::new()
    }

    fn on_binary(&mut self, data: Bytes) -> Vec<HandlerAction> {
        self.received += 1;
        println!("[echo #{}] {} bytes binary", self.received, data.len());
        Vec::new()
    }

    fn on_connected(&mut self) -> Vec<HandlerAction> {
        println!("Connected!");
        vec![HandlerAction::SendText("Hello from the handler".into())]
    }

    fn on_disconnected(&mut self) {
        println!("Disconnected.");
    }

    fn on_error(&mut self, error: &Error) -> Vec<HandlerAction> {
        eprintln!("Error: {error}");
        Vec::new()
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();

    let url = std::env::var("WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:8080".to_string());
    let config = WebSocketConfig::builder()
        .ping_interval(Duration::from_secs(10))
        .build()
        .expect("valid config");

    let client =
        WsClient::builder("echo", url.as_str(), config)?.spawn(EchoHandler { received: 0 });

    println!("Connecting to {url} ...");
    client.connect().await?;

    for i in 1..=3 {
        client.send_text(format!("Test message #{i}")).await?;
    }
    client
        .send_binary(Bytes::from_static(b"\x01\x02\x03"))
        .await?;

    // wait for the echoes
    tokio::time::sleep(Duration::from_secs(2)).await;

    println!("Disconnecting...");
    client.disconnect().await;

    Ok(())
}
