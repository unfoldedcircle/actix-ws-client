//! The Actix actor around a [`WsClient`].

use crate::message::{
    Close, Connect, Disconnect, IsConnected, Reconnect, SendBinary, SendText, Stop,
};
use actix::prelude::*;
use ucr_ws_client::{
    Error, IntoClientRequest, WebSocketConfig, WebSocketMessageHandler, WsClient, WsClientBuilder,
};

/// A generic WebSocket client actor.
///
/// This actor manages a WebSocket connection, handles reconnection with jittered
/// exponential backoff and keep-alive pings, and forwards received messages to a
/// provided [`WebSocketMessageHandler`].
///
/// The actor is a thin wrapper: it starts a [`WsClient`] and passes every message on
/// to it, in the order of its mailbox. The handler is called by the task of that
/// client, on the thread of the actor.
///
/// # Lifecycle
///
/// The address returned by `start()` is the handle of the client. The client runs for
/// as long as an address (or a recipient) of it exists — keep it also for a client
/// that only receives. When the last address is dropped, the client closes its
/// connection gracefully and stops, as it does on a [`Stop`] message. Weak addresses
/// do not keep a client running.
pub struct GenericWebSocketClient<H>
where
    H: WebSocketMessageHandler,
{
    // What the client is started from, until the actor is started.
    parts: Option<(WsClientBuilder, H)>,
    // The running client. Dropped with the actor: the client stops then.
    client: Option<WsClient>,
}

impl<H> GenericWebSocketClient<H>
where
    H: WebSocketMessageHandler,
{
    /// Creates a new `GenericWebSocketClient` actor.
    ///
    /// # Arguments
    ///
    /// * `id` - A unique identifier for this client (used in logging).
    /// * `request` - The WebSocket URL or request to connect to.
    /// * `config` - Connection, reconnection and keep-alive configuration.
    /// * `handler` - An implementation of [`WebSocketMessageHandler`] to handle received messages.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::InvalidRequest`] if the request cannot be connected: it is
    /// not a valid request, its URL scheme is not `ws` or `wss`, it has no host, or it
    /// is a `wss` URL and the crate is built without a TLS backend.
    pub fn new<R, S>(id: S, request: R, config: WebSocketConfig, handler: H) -> Result<Self, Error>
    where
        R: IntoClientRequest + Unpin,
        S: Into<String>,
    {
        let builder = WsClient::builder(id, request, config)?;
        Ok(Self {
            parts: Some((builder, handler)),
            client: None,
        })
    }

    /// Sets a URL provider that is polled once before every connection attempt.
    ///
    /// Returning `Some(url)` replaces the request URL for this and subsequent
    /// attempts (headers of the original request are preserved); `None` keeps the
    /// current request. An invalid URL fails the attempt with
    /// [`Error::InvalidRequest`] and follows the normal reconnect policy.
    ///
    /// This allows consumers with their own address resolution (DNS/IP caching) to
    /// refresh the target between attempts.
    pub fn with_url_provider<F>(mut self, provider: F) -> Self
    where
        F: FnMut() -> Option<String> + Send + 'static,
    {
        self.parts = self
            .parts
            .map(|(builder, handler)| (builder.url_provider(provider), handler));
        self
    }

    /// The running client. Messages are only handled by a started actor.
    fn client(&self) -> &WsClient {
        self.client.as_ref().expect("actor is started")
    }
}

impl<H: WebSocketMessageHandler> Actor for GenericWebSocketClient<H> {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        if let Some((builder, handler)) = self.parts.take() {
            let (client, driver) = builder.build(handler);
            // Detached from the context of the actor, which would otherwise never be
            // idle: an actor without an address only stops when it has no work left.
            actix::spawn(driver);
            self.client = Some(client);
        }
    }
}

impl<H: WebSocketMessageHandler> Handler<IsConnected> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<bool>;

    fn handle(&mut self, _msg: IsConnected, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(self.client().is_connected())
    }
}

impl<H: WebSocketMessageHandler> Handler<Connect> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<Result<(), Error>>;

    fn handle(&mut self, _msg: Connect, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(self.client().connect())
    }
}

impl<H: WebSocketMessageHandler> Handler<Disconnect> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<()>;

    fn handle(&mut self, _msg: Disconnect, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(self.client().disconnect())
    }
}

impl<H: WebSocketMessageHandler> Handler<Stop> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<()>;

    fn handle(&mut self, _msg: Stop, ctx: &mut Context<Self>) -> Self::Result {
        let stopped = self.client().stop();
        ctx.stop();
        Box::pin(stopped)
    }
}

impl<H: WebSocketMessageHandler> Handler<Close> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<Result<(), Error>>;

    fn handle(&mut self, msg: Close, _ctx: &mut Context<Self>) -> Self::Result {
        if msg.reconnect {
            Box::pin(self.client().close_and_reconnect(msg.code, msg.reason))
        } else {
            Box::pin(self.client().close(msg.code, msg.reason))
        }
    }
}

impl<H: WebSocketMessageHandler> Handler<Reconnect> for GenericWebSocketClient<H> {
    type Result = ();

    fn handle(&mut self, _msg: Reconnect, _ctx: &mut Context<Self>) {
        self.client().reconnect();
    }
}

impl<H: WebSocketMessageHandler> Handler<SendText> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<Result<(), Error>>;

    fn handle(&mut self, msg: SendText, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(self.client().send_text(msg.text))
    }
}

impl<H: WebSocketMessageHandler> Handler<SendBinary> for GenericWebSocketClient<H> {
    type Result = ResponseFuture<Result<(), Error>>;

    fn handle(&mut self, msg: SendBinary, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(self.client().send_binary(msg.data))
    }
}
