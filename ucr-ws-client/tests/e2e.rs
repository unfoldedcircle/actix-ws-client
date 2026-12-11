//! End-to-end tests of the async API against a real, local `tokio-tungstenite`
//! server.
//!
//! These cover the happy path over actual TCP. All hard logic paths (reconnection,
//! keep-alive, stale generations) are covered deterministically by the unit tests
//! inside the crate; the `actix-ucr-ws-client` crate runs more end-to-end tests
//! through its actor.

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::protocol::Message;
use ucr_ws_client::{
    DisconnectReason, Error, HandlerAction, WebSocketConfig, WebSocketMessageHandler, WsClient,
    WsEvent, WsEvents,
};

/// Spawns a WebSocket echo server; returns its `ws://` URL.
async fn spawn_echo_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                let (mut sink, mut source) = ws.split();
                while let Some(Ok(msg)) = source.next().await {
                    match msg {
                        Message::Text(_) | Message::Binary(_) => {
                            if sink.send(msg).await.is_err() {
                                break;
                            }
                        }
                        Message::Close(_) => {
                            let _ = sink.send(Message::Close(None)).await;
                            break;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    format!("ws://{addr}")
}

fn config() -> WebSocketConfig {
    WebSocketConfig::builder().build().unwrap()
}

/// The next event of the stream; fails the test if none arrives.
async fn next(events: &mut WsEvents) -> WsEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("timed out waiting for an event")
        .expect("the client stopped")
}

#[tokio::test]
async fn event_stream_echo_roundtrip() {
    let url = spawn_echo_server().await;
    let (client, mut events) = WsClient::builder("e2e", url.as_str(), config())
        .unwrap()
        .spawn_events();

    client.connect().await.unwrap();
    assert!(client.is_connected().await);
    assert_eq!(next(&mut events).await, WsEvent::Connected);

    client.send_text("hello e2e").await.unwrap();
    assert_eq!(next(&mut events).await, WsEvent::Text("hello e2e".into()));

    client
        .send_binary(Bytes::from_static(b"\x01\x02\x03"))
        .await
        .unwrap();
    assert_eq!(
        next(&mut events).await,
        WsEvent::Binary(Bytes::from_static(b"\x01\x02\x03"))
    );

    // Resolves once the close handshake is complete.
    client.disconnect().await;
    assert!(!client.is_connected().await);
    assert_eq!(
        next(&mut events).await,
        WsEvent::Closed(DisconnectReason::ClosedLocally)
    );
    assert_eq!(next(&mut events).await, WsEvent::Disconnected);

    // The client keeps running: it connects again.
    client.connect().await.unwrap();
    assert_eq!(next(&mut events).await, WsEvent::Connected);

    client.stop().await;
    assert_eq!(client.connect().await, Err(Error::Stopped));
}

#[tokio::test]
async fn event_stream_as_a_futures_stream_ends_with_the_client() {
    let url = spawn_echo_server().await;
    let (client, events) = WsClient::builder("e2e", url.as_str(), config())
        .unwrap()
        .spawn_events();
    client.connect().await.unwrap();
    client.send_text("one").await.unwrap();
    // Sent without waiting for the result.
    drop(client.send_text("two"));

    // Dropping the last handle stops the client.
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(client);
    let texts: Vec<String> = events
        .filter_map(|event| async move {
            match event {
                WsEvent::Text(text) => Some(text),
                _ => None,
            }
        })
        .collect()
        .await;

    assert_eq!(texts, ["one", "two"]);
}

/// Greets the server on every connection and reports the echo.
struct Greeter(tokio::sync::mpsc::UnboundedSender<String>);

impl WebSocketMessageHandler for Greeter {
    fn on_connected(&mut self) -> Vec<HandlerAction> {
        vec![HandlerAction::SendText("hello from the handler".into())]
    }

    fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
        let _ = self.0.send(text);
        Vec::new()
    }
}

#[tokio::test]
async fn handler_answers_from_its_callbacks() {
    let url = spawn_echo_server().await;
    let (tx, mut echoes) = tokio::sync::mpsc::unbounded_channel();
    let client = WsClient::builder("e2e", url.as_str(), config())
        .unwrap()
        .spawn(Greeter(tx));

    client.connect().await.unwrap();

    let echo = tokio::time::timeout(Duration::from_secs(5), echoes.recv())
        .await
        .expect("timed out waiting for the echo");
    assert_eq!(echo.as_deref(), Some("hello from the handler"));
    client.stop().await;
}

/// A client on a multi-threaded runtime, used from several tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handle_is_shared_between_tasks() {
    let url = spawn_echo_server().await;
    let (client, mut events) = WsClient::builder("e2e", url.as_str(), config())
        .unwrap()
        .spawn_events();
    client.connect().await.unwrap();

    let senders: Vec<_> = (0..4)
        .map(|task| {
            let client = client.clone();
            tokio::spawn(async move {
                for i in 0..25 {
                    client.send_text(format!("{task}:{i}")).await.unwrap();
                }
            })
        })
        .collect();
    for sender in senders {
        sender.await.unwrap();
    }

    let mut echoes = 0;
    while echoes < 100 {
        if let WsEvent::Text(_) = next(&mut events).await {
            echoes += 1;
        }
    }
    client.stop().await;
}
