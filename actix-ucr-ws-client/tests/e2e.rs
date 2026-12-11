//! End-to-end tests against a real, local `tokio-tungstenite` server.
//!
//! These cover the happy path over actual TCP: connect (including an HTTP redirect),
//! echo round-trips, and the graceful close handshake. All hard logic paths
//! (reconnection, keep-alive, stale generations) are covered deterministically by the
//! unit tests inside the crate.

use actix::prelude::*;
use actix_ucr_ws_client::{
    Close, Connect, Disconnect, DisconnectReason, Error, GenericWebSocketClient, HandlerAction,
    IsConnected, Reconnect, SendBinary, SendText, Stop, WebSocketConfig, WebSocketMessageHandler,
};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::tungstenite::protocol::frame::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

#[derive(Clone, Default)]
struct RecordingHandler {
    log: Arc<Mutex<Vec<String>>>,
}

impl RecordingHandler {
    fn contains(&self, entry: &str) -> bool {
        self.log.lock().unwrap().iter().any(|e| e == entry)
    }

    fn count(&self, entry: &str) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == entry)
            .count()
    }
}

impl WebSocketMessageHandler for RecordingHandler {
    fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
        self.log.lock().unwrap().push(format!("text:{text}"));
        Vec::new()
    }
    fn on_binary(&mut self, data: Bytes) -> Vec<HandlerAction> {
        self.log
            .lock()
            .unwrap()
            .push(format!("binary:{}", data.len()));
        Vec::new()
    }
    fn on_connected(&mut self) -> Vec<HandlerAction> {
        self.log.lock().unwrap().push("connected".into());
        Vec::new()
    }
    fn on_closed(&mut self, reason: &DisconnectReason) -> Vec<HandlerAction> {
        let entry = match reason {
            DisconnectReason::ClosedByServer { code, reason } => {
                format!("closed-by-server:{code:?}:{reason}")
            }
            other => format!("closed:{other:?}"),
        };
        self.log.lock().unwrap().push(entry);
        Vec::new()
    }
    fn on_disconnected(&mut self) {
        self.log.lock().unwrap().push("disconnected".into());
    }
    fn on_error(&mut self, error: &Error) -> Vec<HandlerAction> {
        self.log.lock().unwrap().push(format!("error:{error}"));
        Vec::new()
    }
}

/// Spawns a WebSocket echo server; returns its `ws://` URL.
async fn spawn_echo_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let ws = match tokio_tungstenite::accept_async(stream).await {
                    Ok(ws) => ws,
                    Err(_) => return,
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
                        Message::Ping(payload) => {
                            let _ = sink.send(Message::Pong(payload)).await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    format!("ws://{addr}")
}

/// Spawns a server that closes every connection with status 4002 right after the
/// handshake, and reports the close frames it receives from clients.
async fn spawn_closing_server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let log = received.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let log = log.clone();
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                let first = ws.next().await;
                if let Some(Ok(Message::Close(Some(close)))) = first {
                    // client-initiated close: record it and finish the handshake
                    log.lock()
                        .unwrap()
                        .push(format!("{}:{}", u16::from(close.code), close.reason));
                    return;
                }
                let _ = ws
                    .close(Some(CloseFrame {
                        code: CloseCode::from(4002),
                        reason: "maintenance".into(),
                    }))
                    .await;
                while let Some(Ok(_)) = ws.next().await {}
            });
        }
    });
    (format!("ws://{addr}"), received)
}

/// Spawns a plain HTTP server that 302-redirects every request to `target`.
async fn spawn_redirect_server(target: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let target = target.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let response = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    format!("ws://{addr}")
}

fn start_client(
    url: &str,
    handler: RecordingHandler,
) -> Addr<GenericWebSocketClient<RecordingHandler>> {
    let config = WebSocketConfig::builder().build().unwrap();
    GenericWebSocketClient::new("e2e", url, config, handler)
        .unwrap()
        .start()
}

async fn wait_until<F: Fn() -> bool>(cond: F, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[actix_rt::test]
async fn echo_roundtrip() {
    let url = spawn_echo_server().await;
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());

    client.send(Connect).await.unwrap().unwrap();
    assert!(client.send(IsConnected).await.unwrap());
    assert!(handler.contains("connected"));

    client
        .send(SendText::new("hello e2e"))
        .await
        .unwrap()
        .unwrap();
    wait_until(|| handler.contains("text:hello e2e"), "text echo").await;

    client
        .send(SendBinary::new(Bytes::from_static(b"\x01\x02\x03")))
        .await
        .unwrap()
        .unwrap();
    wait_until(|| handler.contains("binary:3"), "binary echo").await;
}

#[actix_rt::test]
async fn graceful_disconnect_close_handshake() {
    let url = spawn_echo_server().await;
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());

    client.send(Connect).await.unwrap().unwrap();
    client.send(Disconnect).await.unwrap();

    assert!(!client.send(IsConnected).await.unwrap());
    wait_until(
        || handler.count("disconnected") == 1,
        "disconnected callback",
    )
    .await;

    // no reconnection after a graceful disconnect
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(handler.count("connected"), 1);
    assert_eq!(handler.count("disconnected"), 1);
}

#[actix_rt::test]
async fn server_close_code_and_reason_are_reported() {
    let (url, _) = spawn_closing_server().await;
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());

    client.send(Connect).await.unwrap().unwrap();
    // any message makes the server close the connection with its status
    client.send(SendText::new("hello")).await.unwrap().unwrap();

    wait_until(
        || handler.contains("closed-by-server:Some(4002):maintenance"),
        "server close status",
    )
    .await;
    client.send(Disconnect).await.unwrap();
}

#[actix_rt::test]
async fn close_message_delivers_code_and_reason_to_the_server() {
    let (url, received) = spawn_closing_server().await;
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());

    client.send(Connect).await.unwrap().unwrap();
    client
        .send(Close::new(4100, "standby"))
        .await
        .unwrap()
        .unwrap();

    wait_until(
        || received.lock().unwrap().iter().any(|c| c == "4100:standby"),
        "close frame at the server",
    )
    .await;
    assert!(!client.send(IsConnected).await.unwrap());
}

#[actix_rt::test]
async fn connect_follows_http_redirect() {
    let echo_url = spawn_echo_server().await;
    let redirect_url = spawn_redirect_server(echo_url).await;

    let handler = RecordingHandler::default();
    let client = start_client(&redirect_url, handler.clone());

    client.send(Connect).await.unwrap().unwrap();
    assert!(client.send(IsConnected).await.unwrap());

    client
        .send(SendText::new("via redirect"))
        .await
        .unwrap()
        .unwrap();
    wait_until(
        || handler.contains("text:via redirect"),
        "echo via redirect",
    )
    .await;
}

#[actix_rt::test]
async fn oversized_inbound_message_drops_and_reconnects() {
    let url = spawn_echo_server().await;
    let handler = RecordingHandler::default();
    let config = WebSocketConfig::builder()
        .max_message_size(1024usize)
        .initial_backoff(Duration::from_millis(50))
        .build()
        .unwrap();
    let client = GenericWebSocketClient::new("e2e", url.as_str(), config, handler.clone())
        .unwrap()
        .start();

    client.send(Connect).await.unwrap().unwrap();

    // small message passes
    client.send(SendText::new("small")).await.unwrap().unwrap();
    wait_until(|| handler.contains("text:small"), "small echo").await;

    // the 4 KiB echo exceeds the 1 KiB inbound limit -> read error -> reconnect
    let big = "x".repeat(4096);
    client
        .send(SendText::new(big.clone()))
        .await
        .unwrap()
        .unwrap();

    wait_until(
        || handler.count("connected") == 2,
        "reconnect after capacity error",
    )
    .await;
    assert!(
        !handler.contains(&format!("text:{big}")),
        "oversized echo must not be delivered"
    );
    assert_eq!(handler.count("disconnected"), 1);
}

#[actix_rt::test]
async fn connect_to_unreachable_server_fails() {
    let handler = RecordingHandler::default();
    // reserved port with nothing listening; short timeout in case the port is
    // silently dropped instead of refused
    let config = WebSocketConfig::builder()
        .connect_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let client = GenericWebSocketClient::new("e2e", "ws://127.0.0.1:9", config, handler.clone())
        .unwrap()
        .start();

    let result = client.send(Connect).await.unwrap();
    assert!(result.is_err());
    assert!(!client.send(IsConnected).await.unwrap());
    // failed connect is not a disconnect (edge-triggered contract)
    assert_eq!(handler.count("disconnected"), 0);
}

/// The server is still sending while the client disconnects. The client has to
/// complete the close handshake instead of dropping the socket: read until the server
/// answered the close frame and closed the connection.
#[actix_rt::test]
async fn local_close_completes_the_close_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let observed = Arc::new(Mutex::new(Vec::new()));
    let log = observed.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        // Keep sending events while the client closes.
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(300) {
            if let Err(e) = ws.send(Message::Text("event".into())).await {
                log.lock().unwrap().push(format!("send error: {e}"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Then read what the client sent; the close frame is answered by the server.
        loop {
            let entry = match ws.next().await {
                Some(Ok(Message::Text(text))) => format!("text:{text}"),
                Some(Ok(Message::Close(Some(close)))) => {
                    format!("close:{}", u16::from(close.code))
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => format!("read error: {e}"),
                None => "end".to_string(),
            };
            let done = entry == "end" || entry.starts_with("read error");
            log.lock().unwrap().push(entry);
            if done {
                break;
            }
        }
    });

    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());
    client.send(Connect).await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    client
        .send(SendText::new("last words"))
        .await
        .unwrap()
        .unwrap();
    client.send(Disconnect).await.unwrap();

    wait_until(
        || {
            let log = observed.lock().unwrap();
            log.iter().any(|e| e == "end" || e.contains("error"))
        },
        "server finished",
    )
    .await;
    assert_eq!(
        *observed.lock().unwrap(),
        ["text:last words", "close:1000", "end"]
    );
}

#[actix_rt::test]
async fn server_ping_is_answered_with_exactly_one_pong() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let pongs = Arc::new(Mutex::new(Vec::new()));
    let log = pongs.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        for payload in [b"1", b"2"] {
            ws.send(Message::Ping(Bytes::from_static(payload)))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        while let Ok(Some(Ok(msg))) =
            tokio::time::timeout(Duration::from_millis(200), ws.next()).await
        {
            if let Message::Pong(payload) = msg {
                log.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&payload).to_string());
            }
        }
        log.lock().unwrap().push("done".into());
    });

    let client = start_client(&url, RecordingHandler::default());
    client.send(Connect).await.unwrap().unwrap();

    wait_until(
        || pongs.lock().unwrap().iter().any(|e| e == "done"),
        "server collected the pongs",
    )
    .await;
    assert_eq!(*pongs.lock().unwrap(), ["1", "2", "done"]);
    client.send(Disconnect).await.unwrap();
}

/// The transport answers the close frame of the server, with the status of the
/// server. The client must not add a reply of its own.
#[actix_rt::test]
async fn server_close_is_answered_once_with_its_status() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let observed = Arc::new(Mutex::new(Vec::new()));
    let log = observed.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.close(Some(CloseFrame {
            code: CloseCode::from(4002),
            reason: "maintenance".into(),
        }))
        .await
        .unwrap();
        loop {
            let entry = match ws.next().await {
                Some(Ok(Message::Close(Some(close)))) => {
                    format!("close:{}", u16::from(close.code))
                }
                Some(Ok(other)) => format!("unexpected:{other:?}"),
                Some(Err(e)) => format!("read error: {e}"),
                None => "end".to_string(),
            };
            let done = entry == "end" || entry.starts_with("read error");
            log.lock().unwrap().push(entry);
            if done {
                break;
            }
        }
    });

    let handler = RecordingHandler::default();
    let config = WebSocketConfig::builder()
        .max_reconnect_attempts(0u32)
        .build()
        .unwrap();
    let client = GenericWebSocketClient::new("e2e", url.as_str(), config, handler.clone())
        .unwrap()
        .start();
    client.send(Connect).await.unwrap().unwrap();

    wait_until(
        || {
            let log = observed.lock().unwrap();
            log.iter().any(|e| e == "end" || e.contains("error"))
        },
        "server finished",
    )
    .await;
    assert_eq!(*observed.lock().unwrap(), ["close:4002", "end"]);
    assert!(handler.contains("closed-by-server:Some(4002):maintenance"));
}

/// Records the frames a server receives until the client is gone.
async fn spawn_observing_server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let observed = Arc::new(Mutex::new(Vec::new()));
    let log = observed.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        loop {
            let entry = match ws.next().await {
                Some(Ok(Message::Close(Some(close)))) => {
                    format!("close:{}", u16::from(close.code))
                }
                Some(Ok(other)) => format!("{other:?}"),
                Some(Err(e)) => format!("read error: {e}"),
                None => "end".to_string(),
            };
            let done = entry == "end" || entry.starts_with("read error");
            log.lock().unwrap().push(entry);
            if done {
                break;
            }
        }
    });
    (url, observed)
}

#[actix_rt::test]
async fn dropping_the_last_address_closes_the_connection_cleanly() {
    let (url, observed) = spawn_observing_server().await;
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());
    client.send(Connect).await.unwrap().unwrap();

    drop(client);

    wait_until(
        || {
            let log = observed.lock().unwrap();
            log.iter().any(|e| e == "end" || e.contains("error"))
        },
        "server finished",
    )
    .await;
    // The close handshake is completed although the actor is gone.
    assert_eq!(*observed.lock().unwrap(), ["close:1000", "end"]);
    assert_eq!(handler.count("disconnected"), 1);
}

#[actix_rt::test]
async fn stop_resolves_after_a_clean_close() {
    let (url, observed) = spawn_observing_server().await;
    let client = start_client(&url, RecordingHandler::default());
    client.send(Connect).await.unwrap().unwrap();

    client.send(Stop).await.unwrap();

    // Nothing to wait for: the connection is closed when `Stop` resolves.
    assert_eq!(*observed.lock().unwrap(), ["close:1000", "end"]);
    assert!(client.send(IsConnected).await.is_err());
}

/// RFC 6455 §4.1: the handshake key is a nonce, selected randomly for each connection.
#[actix_rt::test]
async fn every_connection_attempt_uses_a_new_handshake_key() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let keys = Arc::new(Mutex::new(Vec::new()));
    let log = keys.clone();
    // Rejects every handshake and records its key.
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
            if let Some(key) = request
                .lines()
                .find_map(|line| line.strip_prefix("sec-websocket-key:"))
            {
                log.lock().unwrap().push(key.trim().to_string());
            }
            let response = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n";
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });

    let config = WebSocketConfig::builder()
        .initial_backoff(Duration::from_millis(10))
        .max_backoff(Duration::from_millis(10))
        .build()
        .unwrap();
    let client =
        GenericWebSocketClient::new("e2e", url.as_str(), config, RecordingHandler::default())
            .unwrap()
            .start();
    assert_eq!(
        client.send(Connect).await.unwrap(),
        Err(Error::Http { status: 503 })
    );
    wait_until(|| keys.lock().unwrap().len() >= 3, "three attempts").await;
    client.send(Disconnect).await.unwrap();

    let keys = keys.lock().unwrap();
    let distinct: std::collections::HashSet<_> = keys.iter().collect();
    assert_eq!(
        distinct.len(),
        keys.len(),
        "every attempt must use its own key: {keys:?}"
    );
}

/// `localhost` resolves to an IPv6 and an IPv4 address on most systems, the server
/// listens on IPv4 only.
#[actix_rt::test]
async fn connects_to_a_host_name_with_several_addresses() {
    let url = spawn_echo_server().await;
    let url = url.replace("127.0.0.1", "localhost");
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());

    client.send(Connect).await.unwrap().unwrap();
    client.send(SendText::new("hello")).await.unwrap().unwrap();
    wait_until(|| handler.contains("text:hello"), "text echo").await;
    client.send(Disconnect).await.unwrap();
}

/// The server goes away without a close frame — its process ended, or the device
/// restarted. That is the most common way a connection is lost, and it is reported as
/// the end of the stream: not as an error, and not as a protocol violation.
#[actix_rt::test]
async fn connection_dropped_by_the_server_is_reported_as_stream_ended() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(ws);
    });

    let handler = RecordingHandler::default();
    let config = WebSocketConfig::builder()
        .max_reconnect_attempts(0u32)
        .build()
        .unwrap();
    let client = GenericWebSocketClient::new("e2e", url.as_str(), config, handler.clone())
        .unwrap()
        .start();
    client.send(Connect).await.unwrap().unwrap();

    wait_until(|| handler.count("disconnected") == 1, "disconnected").await;
    let log = handler.log.lock().unwrap();
    assert!(log.contains(&"closed:StreamEnded".to_string()), "{log:?}");
    assert!(!log.iter().any(|e| e.starts_with("error:")), "{log:?}");
}

// ----------------------------------------------------------------------------
// The actor around the client
// ----------------------------------------------------------------------------

#[actix_rt::test]
async fn recipient_keeps_the_client_running() {
    let url = spawn_echo_server().await;
    let handler = RecordingHandler::default();
    let client = start_client(&url, handler.clone());
    client.send(Connect).await.unwrap().unwrap();

    // A recipient is an address, too.
    let recipient = client.clone().recipient::<SendText>();
    drop(client);
    tokio::time::sleep(Duration::from_millis(200)).await;

    recipient
        .send(SendText::new("still here"))
        .await
        .unwrap()
        .unwrap();
    wait_until(|| handler.contains("text:still here"), "text echo").await;
    assert_eq!(handler.count("disconnected"), 0);

    drop(recipient);
    wait_until(|| handler.contains("disconnected"), "client stopped").await;
}

#[actix_rt::test]
async fn dropping_the_last_address_stops_a_reconnecting_client() {
    // Nothing listens on this port.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    drop(listener);
    let handler = RecordingHandler::default();
    let config = WebSocketConfig::builder()
        .initial_backoff(Duration::from_millis(20))
        .max_backoff(Duration::from_millis(20))
        .build()
        .unwrap();
    let client = GenericWebSocketClient::new("e2e", url.as_str(), config, handler.clone())
        .unwrap()
        .start();
    assert!(client.send(Connect).await.unwrap().is_err());

    drop(client);

    // The client owns the second reference to the handler's log.
    wait_until(|| Arc::strong_count(&handler.log) == 1, "client stopped").await;
}

#[actix_rt::test]
async fn messages_are_executed_in_the_order_of_the_mailbox() {
    let (url, observed) = spawn_observing_server().await;
    let client = start_client(&url, RecordingHandler::default());
    client.send(Connect).await.unwrap().unwrap();

    // Queued without waiting for any of them.
    client.do_send(SendText::new("first"));
    client.do_send(SendText::new("second"));
    client.do_send(Disconnect);
    assert!(!client.send(IsConnected).await.unwrap());

    wait_until(
        || observed.lock().unwrap().iter().any(|e| e == "end"),
        "server finished",
    )
    .await;
    // Messages sent before a disconnect are still written, in order.
    let observed = observed.lock().unwrap();
    assert_eq!(observed.len(), 4, "{observed:?}");
    assert!(observed[0].contains("first"), "{observed:?}");
    assert!(observed[1].contains("second"), "{observed:?}");
    assert_eq!(observed[2..], ["close:1000", "end"]);
}

#[actix_rt::test]
async fn url_provider_and_reconnect_message_reach_the_client() {
    let url = spawn_echo_server().await;
    let handler = RecordingHandler::default();
    let config = WebSocketConfig::builder().build().unwrap();
    let asked = Arc::new(Mutex::new(0));
    let counter = asked.clone();
    // The original URL is never used: the provider names the server.
    let client = GenericWebSocketClient::new("e2e", "ws://127.0.0.1:1", config, handler.clone())
        .unwrap()
        .with_url_provider(move || {
            *counter.lock().unwrap() += 1;
            Some(url.clone())
        })
        .start();
    client.send(Connect).await.unwrap().unwrap();

    client.send(Reconnect).await.unwrap();
    wait_until(|| handler.count("connected") == 2, "second connection").await;

    assert_eq!(*asked.lock().unwrap(), 2);
    assert_eq!(handler.count("disconnected"), 1);
    client.send(Stop).await.unwrap();
}

#[actix_rt::test]
async fn close_with_reconnect_connects_again() {
    let (url, received) = spawn_closing_server().await;
    let handler = RecordingHandler::default();
    let config = WebSocketConfig::builder()
        .initial_backoff(Duration::from_millis(20))
        .build()
        .unwrap();
    let client = GenericWebSocketClient::new("e2e", url.as_str(), config, handler.clone())
        .unwrap()
        .start();
    client.send(Connect).await.unwrap().unwrap();

    // An invalid status is rejected, the connection stays open.
    let result = client.send(Close::new(1006, "")).await.unwrap();
    assert!(matches!(result, Err(Error::InvalidRequest(_))));

    client
        .send(Close::new(4100, "broken session").with_reconnect())
        .await
        .unwrap()
        .unwrap();

    wait_until(|| handler.count("connected") >= 2, "reconnected").await;
    assert!(
        received
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "4100:broken session")
    );
    client.send(Stop).await.unwrap();
}
