//! The handle of a WebSocket client and its builder.

use crate::config::WebSocketConfig;
use crate::core::event::CloseInfo;
use crate::driver::{Command, Driver, DriverParts, UrlProvider};
use crate::error::Error;
use crate::events::{WsEvents, event_stream};
use crate::handler::WebSocketMessageHandler;
use crate::net::connection::Closed;
use crate::net::transport::{Transport, TungsteniteTransport, validate_close, validate_request};
use bytes::Bytes;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request as WsRequest;
use tokio_tungstenite::tungstenite::protocol::Message;

/// The handle of a WebSocket client.
///
/// The client itself is a task that manages the connection, reconnects with jittered
/// exponential backoff and sends keep-alive pings. Create one with
/// [`WsClient::builder`].
///
/// # Lifecycle
///
/// The client runs for as long as a handle of it exists — keep it also for a client
/// that only receives. Handles are cheap to clone. When the last one is dropped, the
/// client closes its connection gracefully and stops, as it does on
/// [`stop`](Self::stop).
///
/// # Requests
///
/// Every method hands its request to the client **when it is called**, in the order
/// of the calls. The returned future only waits for the result: drop it to not wait.
///
/// ```no_run
/// # async fn example(client: ucr_ws_client::WsClient) -> Result<(), ucr_ws_client::Error> {
/// // Wait until the message is written to the socket:
/// client.send_text("first").await?;
/// // Send without waiting:
/// drop(client.send_text("second"));
/// # Ok(())
/// # }
/// ```
///
/// A client that stopped answers with [`Error::Stopped`].
#[derive(Clone, Debug)]
pub struct WsClient {
    commands: mpsc::UnboundedSender<Command>,
}

impl WsClient {
    /// Starts building a client.
    ///
    /// # Arguments
    ///
    /// * `id` - An identifier for this client (used in logging).
    /// * `request` - The WebSocket URL or request to connect to.
    /// * `config` - Connection, reconnection and keep-alive configuration.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::InvalidRequest`] if the request cannot be connected: it is
    /// not a valid request, its URL scheme is not `ws` or `wss`, it has no host, or it
    /// is a `wss` URL and the crate is built without a TLS backend.
    pub fn builder<R, S>(
        id: S,
        request: R,
        config: WebSocketConfig,
    ) -> Result<WsClientBuilder, Error>
    where
        R: IntoClientRequest,
        S: Into<String>,
    {
        let request = request
            .into_client_request()
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        validate_request(&request)?;
        Ok(WsClientBuilder {
            id: id.into(),
            request,
            config,
            url_provider: None,
            transport: Box::new(TungsteniteTransport),
        })
    }

    /// Connects to the server.
    ///
    /// Resolves with the result of the connection attempt: `Ok` once connected (at
    /// once if the client is connected already), the error of a failed attempt, or
    /// [`Error::StateChanged`] if the attempt was cancelled by a disconnect. A request
    /// while an attempt is running joins that attempt.
    pub fn connect(&self) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        let reply = self.request(Command::Connect);
        async move { reply.await.unwrap_or(Err(Error::Stopped)) }
    }

    /// Sends a text message.
    ///
    /// Resolves with `Ok` once the message is written to the socket. Fails with
    /// [`Error::NotConnected`] if the client is not connected, or the connection
    /// ended before the message was written.
    pub fn send_text<T>(
        &self,
        text: T,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<T>
    where
        T: Into<String>,
    {
        self.send(Message::Text(text.into().into()))
    }

    /// Sends a binary message, see [`send_text`](Self::send_text).
    pub fn send_binary<T>(
        &self,
        data: T,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<T>
    where
        T: Into<Bytes>,
    {
        self.send(Message::Binary(data.into()))
    }

    /// Whether the client is connected right now.
    ///
    /// Answered by the client after the requests made before. A client that stopped
    /// is not connected.
    pub fn is_connected(&self) -> impl Future<Output = bool> + Send + 'static + use<> {
        let reply = self.request(Command::IsConnected);
        async move { reply.await.unwrap_or(false) }
    }

    /// Closes the connection with status 1000 (normal closure) and stops
    /// reconnecting. The client keeps running and can [`connect`](Self::connect)
    /// again.
    ///
    /// Resolves once the connection is closed.
    pub fn disconnect(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        closed(self.request(Command::Disconnect))
    }

    /// Closes the connection with a status code and a reason, and stops reconnecting,
    /// like [`disconnect`](Self::disconnect).
    ///
    /// Resolves once the connection is closed.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::InvalidRequest`] for a status code that must not be sent
    /// (RFC 6455 §7.4) or a reason longer than 123 bytes. The connection stays open
    /// then.
    pub fn close<T>(
        &self,
        code: u16,
        reason: T,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<T>
    where
        T: Into<String>,
    {
        self.close_with(code, reason.into(), false)
    }

    /// Closes the connection with a status code and a reason, then reconnects
    /// according to the reconnect policy, as if the connection had been lost.
    ///
    /// Use it to give up on a broken session without hammering the server;
    /// [`reconnect`](Self::reconnect) in contrast reconnects at once.
    ///
    /// # Errors
    ///
    /// See [`close`](Self::close).
    pub fn close_and_reconnect<T>(
        &self,
        code: u16,
        reason: T,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<T>
    where
        T: Into<String>,
    {
        self.close_with(code, reason.into(), true)
    }

    /// Connects again at once with a fresh attempt counter, in every state: closes an
    /// established connection, skips a pending backoff delay, and replaces a running
    /// connection attempt.
    pub fn reconnect(&self) {
        let _ = self.commands.send(Command::Reconnect);
    }

    /// Closes the connection and stops the client. Other handles of it answer with
    /// [`Error::Stopped`] afterwards.
    ///
    /// Resolves once the connection is closed: await it for a clean shutdown.
    pub fn stop(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        closed(self.request(Command::Stop))
    }

    /// Hands a request to the client. The reply channel of a client that stopped is
    /// dropped.
    fn request<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> oneshot::Receiver<T> {
        let (tx, rx) = oneshot::channel();
        let _ = self.commands.send(command(tx));
        rx
    }

    fn send(
        &self,
        msg: Message,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        let (tx, rx) = oneshot::channel();
        let stopped = self.commands.send(Command::Send(msg, tx)).is_err();
        async move {
            if stopped {
                return Err(Error::Stopped);
            }
            // Without an answer, the connection ended before the message was written.
            rx.await.unwrap_or(Err(Error::NotConnected))
        }
    }

    fn close_with(
        &self,
        code: u16,
        reason: String,
        reconnect: bool,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        let reply = validate_close(code, &reason).map(|()| {
            self.request(|reply| Command::Close {
                close: CloseInfo { code, reason },
                reconnect,
                reply,
            })
        });
        async move {
            closed(reply?).await;
            Ok(())
        }
    }
}

/// Waits until the connections named in the reply are closed. A client that stopped
/// has none.
async fn closed(reply: oneshot::Receiver<Vec<Closed>>) {
    for closed in reply.await.unwrap_or_default() {
        closed.wait().await;
    }
}

/// Builder of a [`WsClient`], created with [`WsClient::builder`].
///
/// Finish it with one of:
///
/// - [`spawn`](Self::spawn): the client calls a [`WebSocketMessageHandler`].
/// - [`spawn_events`](Self::spawn_events): the client reports to a [`WsEvents`]
///   stream.
/// - [`build`](Self::build): like `spawn`, for an application that runs the client
///   task itself.
#[must_use = "a builder does nothing until it is spawned or built"]
pub struct WsClientBuilder {
    id: String,
    request: WsRequest,
    config: WebSocketConfig,
    url_provider: Option<UrlProvider>,
    transport: Box<dyn Transport>,
}

impl WsClientBuilder {
    /// Sets a URL provider that is polled once before every connection attempt.
    ///
    /// Returning `Some(url)` replaces the request URL for this and subsequent
    /// attempts (headers of the original request are preserved); `None` keeps the
    /// current request. An invalid URL fails the attempt with
    /// [`Error::InvalidRequest`] and follows the normal reconnect policy.
    ///
    /// This allows consumers with their own address resolution (DNS/IP caching) to
    /// refresh the target between attempts.
    pub fn url_provider<F>(mut self, provider: F) -> Self
    where
        F: FnMut() -> Option<String> + Send + 'static,
    {
        self.url_provider = Some(Box::new(provider));
        self
    }

    /// Injects a [`Transport`] (used by tests).
    #[cfg(test)]
    pub(crate) fn transport(mut self, transport: impl Transport) -> Self {
        self.transport = Box::new(transport);
        self
    }

    /// Starts the client as a Tokio task. Received messages and connection state
    /// changes are passed to `handler`.
    ///
    /// # Panics
    ///
    /// Panics if called outside of a Tokio runtime.
    pub fn spawn<H>(self, handler: H) -> WsClient
    where
        H: WebSocketMessageHandler,
    {
        let (client, driver) = self.build(handler);
        tokio::spawn(driver);
        client
    }

    /// Starts the client as a Tokio task. Received messages and connection state
    /// changes are reported as [`WsEvent`](crate::WsEvent)s of the returned stream.
    ///
    /// # Panics
    ///
    /// Panics if called outside of a Tokio runtime.
    pub fn spawn_events(self) -> (WsClient, WsEvents) {
        let (handler, outbox, events) = event_stream();
        let (client, driver) = self.build_driver(handler, Some(outbox));
        tokio::spawn(driver);
        (client, events)
    }

    /// Creates the client without starting it: the returned [`WsDriver`] is the task
    /// of the client, to be run by the application.
    pub fn build<H>(self, handler: H) -> (WsClient, WsDriver)
    where
        H: WebSocketMessageHandler,
    {
        self.build_driver(handler, None)
    }

    fn build_driver<H>(
        self,
        handler: H,
        outbox: Option<crate::events::Outbox>,
    ) -> (WsClient, WsDriver)
    where
        H: WebSocketMessageHandler,
    {
        let (commands_tx, commands) = mpsc::unbounded_channel();
        let driver = Driver::new(DriverParts {
            id: self.id,
            request: self.request,
            config: self.config,
            handler,
            transport: self.transport,
            commands,
            outbox,
            url_provider: self.url_provider,
        });
        let client = WsClient {
            commands: commands_tx,
        };
        (client, WsDriver(Box::pin(driver.run())))
    }
}

/// The task of a WebSocket client that is not started yet, see
/// [`WsClientBuilder::build`].
///
/// Run it to completion on a Tokio runtime, e.g. with `tokio::spawn(driver)` or
/// `tokio::task::spawn_local(driver)`: the client needs Tokio's timers and network
/// I/O. It completes when the client stopped. Requests made before it runs are
/// executed once it does.
#[must_use = "the client does nothing unless its driver is run"]
pub struct WsDriver(Pin<Box<dyn Future<Output = ()> + Send>>);

impl Future for WsDriver {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.as_mut().poll(cx)
    }
}

impl std::fmt::Debug for WsDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsDriver").finish_non_exhaustive()
    }
}
