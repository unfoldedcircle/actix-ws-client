//! Echo client reading an event stream.
//!
//! Start any WebSocket echo server, e.g. `websocat -s 8080`, then:
//!
//! ```sh
//! cargo run -p ucr-ws-client --example echo_events
//! # or with a custom endpoint and debug logging:
//! WS_URL=wss://echo.websocket.org RUST_LOG=debug cargo run -p ucr-ws-client --example echo_events
//! ```

use bytes::Bytes;
use env_logger::Env;
use std::time::Duration;
use ucr_ws_client::{Error, WebSocketConfig, WsClient, WsEvent};

#[tokio::main]
async fn main() -> Result<(), Error> {
    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();

    let url = std::env::var("WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:8080".to_string());
    let config = WebSocketConfig::builder()
        .ping_interval(Duration::from_secs(10))
        .build()
        .expect("valid config");

    let (client, mut events) = WsClient::builder("echo", url.as_str(), config)?.spawn_events();

    println!("Connecting to {url} ...");
    client.connect().await?;

    // Send from a task of its own, while this one reads the events.
    let sender = client.clone();
    tokio::spawn(async move {
        for i in 1..=3 {
            if let Err(error) = sender.send_text(format!("Test message #{i}")).await {
                eprintln!("Sending failed: {error}");
            }
        }
        let _ = sender
            .send_binary(Bytes::from_static(b"\x01\x02\x03"))
            .await;

        // wait for the echoes
        tokio::time::sleep(Duration::from_secs(2)).await;
        println!("Stopping...");
        sender.stop().await;
    });

    // The stream ends when the client stopped.
    let mut received = 0;
    while let Some(event) = events.recv().await {
        match event {
            WsEvent::Connected => println!("Connected!"),
            WsEvent::Text(text) => {
                received += 1;
                println!("[echo #{received}] {text}");
            }
            WsEvent::Binary(data) => {
                received += 1;
                println!("[echo #{received}] {} bytes binary", data.len());
            }
            WsEvent::Closed(reason) => println!("Connection closed: {reason:?}"),
            WsEvent::Disconnected => println!("Disconnected."),
            WsEvent::Error(error) => eprintln!("Error: {error}"),
            _ => {}
        }
    }

    Ok(())
}
