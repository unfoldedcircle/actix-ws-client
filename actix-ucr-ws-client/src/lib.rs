//! # Actix UCR WS Client
//!
//! An [Actix](https://actix.rs) actor for the WebSocket client of the
//! [`ucr_ws_client`] crate.
//!
//! This crate provides a [`GenericWebSocketClient`] actor that manages a WebSocket
//! connection, including automatic reconnection with jittered exponential backoff and
//! ping/pong keep-alive. The actor is a thin wrapper around
//! [`ucr_ws_client::WsClient`]: see that crate and `README.md` for the design, the
//! TLS backends and the configuration.
//!
//! ## Lifecycle
//!
//! The address returned by `start()` is the handle of the client: the client runs for
//! as long as an address of it exists. When the last address is dropped, or on a
//! [`Stop`] message, the client closes its connection gracefully and stops.
//!
//! ## Callback contract
//!
//! [`WebSocketMessageHandler::on_connected`] and
//! [`WebSocketMessageHandler::on_disconnected`] are edge-triggered and balanced:
//! exactly one `on_disconnected` per preceding `on_connected`, never duplicated.
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use actix::prelude::*;
//! use actix_ucr_ws_client::{GenericWebSocketClient, HandlerAction, WebSocketConfig, WebSocketMessageHandler, Connect, SendText};
//! use bytes::Bytes;
//!
//! struct MyHandler;
//!
//! impl WebSocketMessageHandler for MyHandler {
//!     fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
//!         println!("Received text: {text}");
//!         Vec::new()
//!     }
//!
//!     fn on_binary(&mut self, data: Bytes) -> Vec<HandlerAction> {
//!         println!("Received binary: {} bytes", data.len());
//!         Vec::new()
//!     }
//! }
//!
//! #[actix_rt::main]
//! async fn main() {
//!     let config = WebSocketConfig::builder().build().unwrap();
//!     let handler = MyHandler;
//!     let url = "ws://127.0.0.1:8080";
//!
//!     let client = GenericWebSocketClient::new("my-client", url, config, handler)
//!         .unwrap()
//!         .start();
//!
//!     // Connect to the server
//!     client.send(Connect).await.unwrap().unwrap();
//!
//!     // Send a message
//!     client.send(SendText::new("Hello!")).await.unwrap().unwrap();
//! }
//! ```

#![forbid(non_ascii_idents)]
#![deny(unsafe_code)]
#![deny(missing_docs)]

mod actor;
mod message;

pub use actor::GenericWebSocketClient;
pub use message::{Close, Connect, Disconnect, IsConnected, Reconnect, SendBinary, SendText, Stop};
#[cfg(any(feature = "native-tls", feature = "rustls-platform-verifier"))]
pub use ucr_ws_client::TlsConnector;
pub use ucr_ws_client::{
    Certificate, DisconnectReason, Error, HandlerAction, TraceDirection, WebSocketConfig,
    WebSocketConfigBuilder, WebSocketConfigBuilderError, WebSocketMessageHandler,
};
