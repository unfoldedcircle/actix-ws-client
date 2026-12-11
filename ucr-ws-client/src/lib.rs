//! # UCR WS Client
//!
//! An async WebSocket client for [Tokio](https://tokio.rs) with automatic
//! reconnection (jittered exponential backoff) and ping/pong keep-alive.
//!
//! A [`WsClient`] is the handle of a client task that manages the connection. The
//! client reports received messages and connection state changes in one of two ways:
//!
//! - as [`WsEvent`]s of a [`WsEvents`] stream ([`WsClientBuilder::spawn_events`]), or
//! - by calling a [`WebSocketMessageHandler`] ([`WsClientBuilder::spawn`]), whose
//!   callbacks answer with [`HandlerAction`]s: a request/reply protocol without a
//!   handle of the client.
//!
//! The `actix-ucr-ws-client` crate wraps the client in an [Actix](https://actix.rs)
//! actor.
//!
//! ## Design
//!
//! The crate follows the [sans-IO](https://sans-io.readthedocs.io/) pattern: all
//! connection/reconnection/keep-alive policy lives in a pure, synchronous state
//! machine (`core`), which is fully unit-tested without sockets or timers. A thin
//! Tokio task (`driver`) executes the machine's effects and feeds real-world
//! happenings back as events. See `README.md` for the full design description.
//!
//! ## TLS
//!
//! The TLS backend for `wss://` connections is selected with cargo features:
//! `native-tls` (default) or `rustls-platform-verifier`. With rustls the application
//! must install a `CryptoProvider`. See `README.md` for the details and the TLS
//! options of [`WebSocketConfig`].
//!
//! ## Lifecycle
//!
//! The client runs for as long as a [`WsClient`] handle of it exists. When the last
//! handle is dropped, or on [`WsClient::stop`], the client closes its connection
//! gracefully and stops.
//!
//! ## Callback contract
//!
//! [`WebSocketMessageHandler::on_connected`] and
//! [`WebSocketMessageHandler::on_disconnected`] are edge-triggered and balanced:
//! exactly one `on_disconnected` per preceding `on_connected`, never duplicated. The
//! same holds for [`WsEvent::Connected`] and [`WsEvent::Disconnected`].
//!
//! ## Quick Start
//!
//! With an event stream:
//!
//! ```rust,no_run
//! use ucr_ws_client::{Error, WebSocketConfig, WsClient, WsEvent};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let config = WebSocketConfig::builder().build().unwrap();
//!     let (client, mut events) =
//!         WsClient::builder("my-client", "ws://127.0.0.1:8080", config)?.spawn_events();
//!
//!     client.connect().await?;
//!     client.send_text("Hello!").await?;
//!
//!     while let Some(event) = events.recv().await {
//!         match event {
//!             WsEvent::Text(text) => println!("Received text: {text}"),
//!             WsEvent::Disconnected => println!("Disconnected, reconnecting"),
//!             _ => {}
//!         }
//!     }
//!     Ok(())
//! }
//! ```
//!
//! With a handler:
//!
//! ```rust,no_run
//! use ucr_ws_client::{Error, HandlerAction, WebSocketConfig, WebSocketMessageHandler, WsClient};
//!
//! struct MyHandler;
//!
//! impl WebSocketMessageHandler for MyHandler {
//!     fn on_connected(&mut self) -> Vec<HandlerAction> {
//!         vec![HandlerAction::SendText("Hello!".into())]
//!     }
//!
//!     fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
//!         println!("Received text: {text}");
//!         Vec::new()
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let config = WebSocketConfig::builder().build().unwrap();
//!     let client = WsClient::builder("my-client", "ws://127.0.0.1:8080", config)?.spawn(MyHandler);
//!
//!     client.connect().await?;
//!     tokio::time::sleep(std::time::Duration::from_secs(60)).await;
//!     client.stop().await;
//!     Ok(())
//! }
//! ```

#![forbid(non_ascii_idents)]
#![deny(unsafe_code)]
#![deny(missing_docs)]

mod client;
mod config;
mod core;
mod driver;
mod error;
mod events;
mod handler;
mod net;
mod redact;
mod tls;

pub use client::{WsClient, WsClientBuilder, WsDriver};
pub use config::{WebSocketConfig, WebSocketConfigBuilder, WebSocketConfigBuilderError};
pub use error::Error;
pub use events::{WsEvent, WsEvents};
pub use handler::{DisconnectReason, HandlerAction, TraceDirection, WebSocketMessageHandler};
pub use tls::Certificate;
#[cfg(any(feature = "native-tls", feature = "rustls-platform-verifier"))]
pub use tls::TlsConnector;
pub use tokio_tungstenite::tungstenite::client::IntoClientRequest;
