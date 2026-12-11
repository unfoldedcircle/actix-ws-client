//! Tokio driver around the pure [`crate::core::Machine`].
//!
//! The driver is one task performing the I/O the core asks for — connect attempts,
//! connection tasks, timers, user callbacks — and translating real-world happenings
//! back into core [`Event`]s. It contains **no branching policy**: every decision lives
//! in the core, every input here is "wrap as event → `dispatch` → execute effects".

use crate::config::WebSocketConfig;
use crate::core::effect::{Callback, Effect, Teardown};
use crate::core::event::{CloseInfo, Event, Frame};
use crate::core::{CoreConfig, Machine};
use crate::error::Error;
use crate::events::Outbox;
use crate::handler::{HandlerAction, TraceDirection, WebSocketMessageHandler};
use crate::net::connection::{Closed, ConnectionEvent, ConnectionHandle, Timeouts};
use crate::net::reader::ReaderEvent;
use crate::net::transport::{
    BoxSink, BoxStream, ConnectFuture, ConnectOptions, Transport, copy_headers, message_from_frame,
    validate_close, validate_request,
};
use crate::net::writer::WriteItem;
use crate::redact::{self, ActionLog, EffectLog};
use crate::tls::TlsContext;
use log::{debug, info, trace, warn};
use std::pin::Pin;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Interval, Sleep};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request as WsRequest;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig as WsProtocolConfig;

/// Per-attempt URL provider, see [`crate::WsClientBuilder::url_provider`].
pub(crate) type UrlProvider = Box<dyn FnMut() -> Option<String> + Send>;

/// What a [`crate::WsClient`] asks its driver to do.
pub(crate) enum Command {
    /// Resolved with the result of the connection attempt.
    Connect(oneshot::Sender<Result<(), Error>>),
    /// Resolved once the message is written to the socket.
    Send(Message, oneshot::Sender<Result<(), Error>>),
    /// Answered with the connections that are closing.
    Disconnect(oneshot::Sender<Vec<Closed>>),
    /// Like `Disconnect`, with a validated close status.
    Close {
        close: CloseInfo,
        reconnect: bool,
        reply: oneshot::Sender<Vec<Closed>>,
    },
    Reconnect,
    /// Like `Disconnect`, and ends the driver.
    Stop(oneshot::Sender<Vec<Closed>>),
    IsConnected(oneshot::Sender<bool>),
}

/// The established connection: its task and the events it reports.
struct Connection {
    generation: u64,
    task: ConnectionHandle,
    // `None` once the task reported its last event.
    events: Option<mpsc::Receiver<ConnectionEvent>>,
}

/// The task of a WebSocket client: owns the state machine, the handler and the
/// resources of the connection.
///
/// All connection policy lives in a pure, synchronous state machine; the driver only
/// executes its effects.
pub(crate) struct Driver<H>
where
    H: WebSocketMessageHandler,
{
    id: String,
    request: WsRequest,
    config: WebSocketConfig,
    handler: H,
    machine: Machine,
    transport: Box<dyn Transport>,
    commands: mpsc::UnboundedReceiver<Command>,
    // Event stream of a client without a handler of its own.
    outbox: Option<Outbox>,
    // Set once the driver ends: it only closes its connection then.
    stopping: bool,

    // Per-connection resources, created and destroyed by effects, each tagged with
    // the generation it belongs to.
    connection: Option<Connection>,
    connect: Option<(u64, ConnectFuture)>,
    keepalive: Option<(u64, Interval)>,
    reconnect: Option<(u64, Pin<Box<Sleep>>)>,
    // Connections that were torn down and may still be closing in the background.
    closing: Vec<Closed>,

    // Transport halves stashed between connect completion and the
    // StartConnectionTask effect consuming them.
    pending_transport: Option<(BoxSink, BoxStream)>,
    // Reply channels of the connect requests waiting for the running attempt.
    pending_connects: Vec<oneshot::Sender<Result<(), Error>>>,
    // Optional per-attempt URL refresh hook.
    url_provider: Option<UrlProvider>,
    // TLS settings shared by all connection attempts.
    tls: TlsContext,
    // Timestamp of the last traced outbound message (msg_tracing_out).
    last_msg_send_time: Option<Instant>,
}

/// Everything a [`Driver`] is created from.
pub(crate) struct DriverParts<H> {
    pub id: String,
    pub request: WsRequest,
    pub config: WebSocketConfig,
    pub handler: H,
    pub transport: Box<dyn Transport>,
    pub commands: mpsc::UnboundedReceiver<Command>,
    pub outbox: Option<Outbox>,
    pub url_provider: Option<UrlProvider>,
}

impl<H> Driver<H>
where
    H: WebSocketMessageHandler,
{
    /// Creates the driver of a client.
    pub(crate) fn new(parts: DriverParts<H>) -> Self {
        Self {
            id: parts.id,
            request: parts.request,
            machine: Machine::new(CoreConfig::from(&parts.config)),
            tls: TlsContext::new(&parts.config),
            config: parts.config,
            handler: parts.handler,
            transport: parts.transport,
            commands: parts.commands,
            outbox: parts.outbox,
            stopping: false,
            connection: None,
            connect: None,
            keepalive: None,
            reconnect: None,
            closing: Vec::new(),
            pending_transport: None,
            pending_connects: Vec::new(),
            url_provider: parts.url_provider,
            last_msg_send_time: None,
        }
    }

    /// Runs the client until it is stopped or its last handle is dropped, then closes
    /// the connection gracefully: the detached connection task completes the close
    /// handshake after the driver is gone.
    pub(crate) async fn run(mut self) {
        debug!("[{}] WebSocket client started", self.id);
        if self.config.connect_on_start {
            debug!("[{}] Auto-connecting on start", self.id);
            self.dispatch(Event::ConnectRequested);
        }
        loop {
            // Events that do not fit into the event stream: no further frame is read
            // until its consumer caught up.
            let backlog = self.outbox.as_ref().is_some_and(Outbox::flush);
            tokio::select! {
                // In this order. Requests come first: a request made before something
                // happened is executed before it, so that two `connect` requests made
                // together join the same attempt, whatever its result. A received
                // frame comes before the keep-alive tick it answers.
                biased;
                command = self.commands.recv() => match command {
                    Some(Command::Stop(reply)) => {
                        debug!("[{}] Stop requested", self.id);
                        self.shut_down();
                        let _ = reply.send(self.closed());
                        break;
                    }
                    Some(command) => self.on_command(command),
                    None => {
                        debug!("[{}] Last handle dropped: stopping", self.id);
                        self.shut_down();
                        break;
                    }
                },
                (generation, result) = connect_result(&mut self.connect) => {
                    self.on_connect_result(generation, result);
                }
                (generation, event) = connection_event(&mut self.connection), if !backlog => {
                    self.on_connection_event(generation, event);
                }
                generation = reconnect_timer(&mut self.reconnect) => {
                    self.reconnect = None;
                    self.dispatch(Event::ReconnectTimerFired { generation });
                }
                generation = keepalive_tick(&mut self.keepalive) => {
                    self.dispatch(Event::KeepAliveTick { generation });
                }
                () = event_stream_ready(&self.outbox), if backlog => {}
            }
        }
        if let Some(outbox) = &self.outbox {
            outbox.drain().await;
        }
        debug!("[{}] WebSocket client stopped", self.id);
    }

    /// Closes the connection of a client that ends.
    fn shut_down(&mut self) {
        self.stopping = true;
        self.dispatch(Event::DisconnectRequested);
    }

    /// Executes the request of a client handle.
    fn on_command(&mut self, command: Command) {
        match command {
            Command::Connect(reply) => {
                // Resolved by the CompleteConnect effect: at once if the client is
                // connected, else with the result of the connection attempt — the one
                // this request starts, or the one that is running already.
                self.pending_connects.push(reply);
                self.dispatch(Event::ConnectRequested);
            }
            Command::Send(msg, reply) => self.send_message(msg, reply),
            Command::Disconnect(reply) => {
                debug!("[{}] Explicit disconnect requested", self.id);
                self.dispatch(Event::DisconnectRequested);
                let _ = reply.send(self.closed());
            }
            Command::Close {
                close,
                reconnect,
                reply,
            } => {
                debug!(
                    "[{}] Explicit disconnect requested (close code {})",
                    self.id, close.code
                );
                self.dispatch(Event::CloseRequested { close, reconnect });
                let _ = reply.send(self.closed());
            }
            Command::Reconnect => {
                debug!("[{}] Explicit reconnect requested", self.id);
                self.dispatch(Event::ReconnectRequested);
            }
            Command::IsConnected(reply) => {
                let _ = reply.send(self.machine.is_connected());
            }
            // Handled by `run`: it ends the driver.
            Command::Stop(_) => {}
        }
    }

    // ========================================================================
    // EVENT DISPATCH & EFFECT EXECUTION
    // ========================================================================

    /// Feeds an event into the core and executes the returned effects.
    fn dispatch(&mut self, event: Event) {
        let effects = self.machine.on_event(event, Instant::now());
        // Handler actions are collected during effect execution and run after the
        // whole batch, so an action cannot re-enter the machine while the current
        // effect list is still being executed.
        let mut pending_actions: Vec<HandlerAction> = Vec::new();
        for effect in effects {
            trace!("[{}] Executing effect: {}", self.id, EffectLog(&effect));
            match effect {
                Effect::StartConnect {
                    generation,
                    timeout,
                } => self.start_connect(generation, timeout),
                Effect::StartConnectionTask { generation } => self.start_connection(generation),
                Effect::SendFrame { frame } => self.send_core_frame(frame),
                Effect::TearDownConnection { generation, mode } => self.teardown(generation, mode),
                Effect::ArmReconnectTimer { generation, delay } => {
                    self.arm_reconnect_timer(generation, delay)
                }
                Effect::StartKeepAlive {
                    generation,
                    interval,
                } => self.start_keepalive(generation, interval),
                Effect::StopKeepAlive => self.keepalive = None,
                Effect::Emit(callback) => pending_actions.extend(self.emit(callback)),
                Effect::CompleteConnect { result } => {
                    for tx in self.pending_connects.drain(..) {
                        let _ = tx.send(result.clone());
                    }
                }
            }
        }
        trace!(
            "[{}] State: {:?} (#{})",
            self.id,
            self.machine.state(),
            self.machine.generation()
        );
        // A stopping client only closes its connection: it must not send or connect.
        if self.stopping {
            return;
        }
        for action in pending_actions {
            self.execute_action(action);
        }
    }

    /// Executes a [`HandlerAction`] returned from a handler callback.
    fn execute_action(&mut self, action: HandlerAction) {
        trace!(
            "[{}] Executing handler action: {}",
            self.id,
            ActionLog(&action)
        );
        match action {
            HandlerAction::SendText(text) => self.send_handler_frame(Message::Text(text.into())),
            HandlerAction::SendBinary(data) => self.send_handler_frame(Message::Binary(data)),
            HandlerAction::Disconnect => {
                self.dispatch(Event::DisconnectRequested);
            }
            HandlerAction::Close {
                code,
                reason,
                reconnect,
            } => {
                let close = match validate_close(code, &reason) {
                    Ok(()) => CloseInfo { code, reason },
                    Err(error) => {
                        warn!("[{}] {error}: closing with a normal closure", self.id);
                        CloseInfo {
                            code: 1000,
                            reason: String::new(),
                        }
                    }
                };
                self.dispatch(Event::CloseRequested { close, reconnect });
            }
            HandlerAction::Reconnect => {
                self.dispatch(Event::ReconnectRequested);
            }
        }
    }

    /// Sends a handler-originated frame. Frames returned while the connection is not
    /// up (e.g. after a `Disconnect` action in the same batch) are dropped.
    fn send_handler_frame(&mut self, msg: Message) {
        if !self.machine.is_connected() {
            warn!(
                "[{}] Dropping handler frame: not connected (state: {:?})",
                self.id,
                self.machine.state()
            );
            return;
        }
        if self.send_queue_full() {
            warn!("[{}] Dropping handler frame: send queue full", self.id);
            return;
        }
        self.enqueue_write(WriteItem { msg, tx: None });
    }

    /// Enqueues a message to the connection task, tracing outbound text messages when
    /// enabled. Returns false if there is no connection.
    fn enqueue_write(&mut self, item: WriteItem) -> bool {
        let Some(connection) = &self.connection else {
            trace!("[{}] No connection, dropping outbound frame", self.id);
            return false;
        };
        if self.config.msg_tracing_out
            && let Message::Text(text) = &item.msg
            && let Some(text) = self.handler.redact_trace(TraceDirection::Outgoing, text)
        {
            let elapsed = self
                .last_msg_send_time
                .take()
                .map(|i| i.elapsed())
                .unwrap_or_default();
            debug!("[{}] {:4} <- {text}", self.id, elapsed.as_millis());
            self.last_msg_send_time = Some(Instant::now());
        }
        connection.task.enqueue(item)
    }

    /// Whether the write queue reached the configured `max_send_queue`.
    fn send_queue_full(&self) -> bool {
        let queued = self
            .connection
            .as_ref()
            .map_or(0, |connection| connection.task.queue_len());
        self.config.max_send_queue.is_some_and(|max| queued >= max)
    }

    fn start_connect(&mut self, generation: u64, timeout: Duration) {
        // A new attempt supersedes any armed reconnect timer.
        self.reconnect = None;

        // Per-attempt URL refresh hook (e.g. DNS/IP cache of the consumer).
        if let Err(error) = self.refresh_request() {
            // Invalid refreshed URL: fail this attempt through the normal path, as
            // an immediately-failing connection attempt.
            self.connect = Some((generation, Box::pin(async { Err(error) })));
            return;
        }

        debug!("[{}] Connecting (#{generation})", self.id);

        let mut ws_config = WsProtocolConfig::default();
        if let Some(size) = self.config.max_message_size {
            ws_config = ws_config.max_message_size(Some(size));
        }
        if let Some(size) = self.config.max_frame_size {
            ws_config = ws_config.max_frame_size(Some(size));
        }
        let options = ConnectOptions {
            timeout,
            max_redirects: self.config.max_redirects,
            ws_config,
            tcp_nodelay: self.config.tcp_nodelay,
            tls: self.tls.clone(),
        };
        let future = self.transport.connect(self.request.clone(), options);
        self.connect = Some((generation, future));
    }

    /// Feeds the result of a connection attempt into the core.
    fn on_connect_result(&mut self, generation: u64, result: Result<(BoxSink, BoxStream), Error>) {
        self.connect = None;
        let event = match result {
            Ok(transport) => {
                self.pending_transport = Some(transport);
                Event::ConnectSucceeded { generation }
            }
            Err(error) => Event::ConnectFailed { generation, error },
        };
        self.dispatch(event);
        // Drop unclaimed halves if the core ignored the result
        // (stale generation or cancelled attempt).
        self.pending_transport = None;
    }

    /// Polls the URL provider and swaps the request URL if a new one is supplied.
    /// Headers of the current request are preserved.
    fn refresh_request(&mut self) -> Result<(), Error> {
        let Some(provider) = &mut self.url_provider else {
            return Ok(());
        };
        let Some(url) = provider() else {
            return Ok(());
        };
        let mut new_request = url.as_str().into_client_request().map_err(|e| {
            Error::InvalidRequest(format!("provider URL {:?}: {e}", redact::url(&url)))
        })?;
        validate_request(&new_request)?;
        copy_headers(&self.request, &mut new_request, |_| true);
        if new_request.uri() != self.request.uri() {
            debug!("[{}] Using refreshed URL: {}", self.id, redact::url(&url));
        }
        self.request = new_request;
        Ok(())
    }

    /// Starts the connection task.
    fn start_connection(&mut self, generation: u64) {
        let Some((sink, stream)) = self.pending_transport.take() else {
            warn!("[{}] StartConnectionTask without a transport", self.id);
            return;
        };
        let timeouts = Timeouts {
            close: self.config.close_timeout,
            write: self.config.write_timeout,
        };
        let (task, events) = ConnectionHandle::spawn(&self.id, sink, stream, timeouts);
        self.connection = Some(Connection {
            generation,
            task,
            events: Some(events),
        });
    }

    /// Feeds an event of the connection task into the core.
    fn on_connection_event(&mut self, generation: u64, event: Option<ConnectionEvent>) {
        let event = match event {
            Some(ConnectionEvent::Read(ReaderEvent::Frame(frame))) => {
                Event::FrameReceived { generation, frame }
            }
            Some(ConnectionEvent::Read(ReaderEvent::Ended(error))) => {
                Event::StreamEnded { generation, error }
            }
            Some(ConnectionEvent::WriteFailed(error)) => Event::WriteFailed { generation, error },
            // The task has nothing to report anymore.
            None => {
                if let Some(connection) = &mut self.connection {
                    connection.events = None;
                }
                return;
            }
        };
        self.dispatch(event);
    }

    /// Hands a core-originated frame (ping, close) to the connection task.
    fn send_core_frame(&mut self, frame: Frame) {
        match frame {
            // Written before the messages that wait in the queue.
            Frame::Ping(payload) => {
                if let Some(connection) = &self.connection {
                    connection.task.ping(payload);
                }
            }
            // A close frame is the last entry of the queue.
            frame => {
                self.enqueue_write(WriteItem {
                    msg: message_from_frame(frame),
                    tx: None,
                });
            }
        }
    }

    fn teardown(&mut self, generation: u64, mode: Teardown) {
        debug!(
            "[{}] Tearing down connection (#{generation}, {mode:?})",
            self.id
        );
        // Dropping the event receiver stops listening: events of this connection are
        // of no interest anymore.
        if let Some(connection) = self.connection.take() {
            // The task finishes the connection on its own, see `Teardown`.
            self.closing.retain(|closed| !closed.is_closed());
            self.closing.push(connection.task.shut_down(mode));
        }
        self.connect = None;
        self.keepalive = None;
        self.reconnect = None;
        self.pending_transport = None;
    }

    /// The connections that are closing: a handle waits for them, so that the driver
    /// does not have to.
    fn closed(&mut self) -> Vec<Closed> {
        self.closing.retain(|closed| !closed.is_closed());
        self.closing.clone()
    }

    fn arm_reconnect_timer(&mut self, generation: u64, delay: Duration) {
        info!("[{}] Reconnecting in {delay:?}", self.id);
        self.reconnect = Some((generation, Box::pin(tokio::time::sleep(delay))));
    }

    fn start_keepalive(&mut self, generation: u64, interval: Duration) {
        debug!(
            "[{}] Keep-alive started (interval {interval:?}, #{generation})",
            self.id
        );
        // The first tick is due after one interval.
        let start = tokio::time::Instant::now() + interval;
        self.keepalive = Some((generation, tokio::time::interval_at(start, interval)));
    }

    fn emit(&mut self, callback: Callback) -> Vec<HandlerAction> {
        match callback {
            Callback::OnText(text) => {
                if self.config.msg_tracing_in
                    && let Some(text) = self.handler.redact_trace(TraceDirection::Incoming, &text)
                {
                    debug!("[{}] -> {text}", self.id);
                }
                self.handler.on_text(text)
            }
            Callback::OnBinary(data) => self.handler.on_binary(data),
            Callback::OnConnected => {
                info!("[{}] Connected", self.id);
                self.handler.on_connected()
            }
            Callback::OnClosed(reason) => {
                debug!("[{}] Connection closed: {reason:?}", self.id);
                self.handler.on_closed(&reason)
            }
            Callback::OnDisconnected => {
                info!("[{}] Disconnected", self.id);
                self.handler.on_disconnected();
                Vec::new()
            }
            Callback::OnError(error) => {
                info!("[{}] Error: {error}", self.id);
                self.handler.on_error(&error)
            }
            Callback::OnReconnectExhausted => {
                warn!("[{}] Reconnection attempts exhausted, giving up", self.id);
                self.handler.on_reconnect_exhausted()
            }
        }
    }

    /// Sends a message of a client handle. `reply` resolves once the message is
    /// written; dropping it reports that the connection ended before.
    fn send_message(&mut self, msg: Message, reply: oneshot::Sender<Result<(), Error>>) {
        if !self.machine.is_connected() {
            let _ = reply.send(Err(Error::NotConnected));
            return;
        }
        if self.send_queue_full() {
            let _ = reply.send(Err(Error::SendQueueFull));
            return;
        }
        self.enqueue_write(WriteItem {
            msg,
            tx: Some(reply),
        });
    }
}

// ============================================================================
// EVENT SOURCES OF THE DRIVER LOOP
// ============================================================================
//
// Each one waits forever while its resource does not exist.

/// The result of the running connection attempt.
async fn connect_result(
    connect: &mut Option<(u64, ConnectFuture)>,
) -> (u64, Result<(BoxSink, BoxStream), Error>) {
    match connect {
        Some((generation, attempt)) => (*generation, attempt.await),
        None => std::future::pending().await,
    }
}

/// The next event of the connection task; `None` after its last one.
async fn connection_event(connection: &mut Option<Connection>) -> (u64, Option<ConnectionEvent>) {
    match connection {
        Some(Connection {
            generation,
            events: Some(events),
            ..
        }) => (*generation, events.recv().await),
        _ => std::future::pending().await,
    }
}

/// The armed reconnect timer.
async fn reconnect_timer(reconnect: &mut Option<(u64, Pin<Box<Sleep>>)>) -> u64 {
    match reconnect {
        Some((generation, delay)) => {
            delay.await;
            *generation
        }
        None => std::future::pending().await,
    }
}

/// The next tick of the keep-alive timer.
async fn keepalive_tick(keepalive: &mut Option<(u64, Interval)>) -> u64 {
    match keepalive {
        Some((generation, interval)) => {
            interval.tick().await;
            *generation
        }
        None => std::future::pending().await,
    }
}

/// The event stream takes an event again, or nobody reads it anymore.
async fn event_stream_ready(outbox: &Option<Outbox>) {
    match outbox {
        Some(outbox) => outbox.ready().await,
        None => std::future::pending().await,
    }
}

// ============================================================================
// INTEGRATION TESTS (mock transport, no TCP)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::testutil::{
        MockTransport, blocked_sink, broken_pipe, captured_logs, failing_sink, mock_sink,
        scripted_stream, slow_sink, track_sink, track_stream,
    };
    use crate::{DisconnectReason, WebSocketConfig, WsClient, WsClientBuilder, WsEvent};
    use bytes::Bytes;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::{Arc, Mutex};
    use tokio_tungstenite::tungstenite::protocol::frame::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    #[derive(Clone, Default)]
    struct TestHandler {
        log: Arc<Mutex<Vec<String>>>,
        /// Actions returned (and drained) by the next `on_text` call.
        text_actions: Arc<Mutex<Vec<HandlerAction>>>,
        /// Actions returned (and drained) by the next `on_connected` call.
        connected_actions: Arc<Mutex<Vec<HandlerAction>>>,
        /// Actions returned (and drained) by the next `on_closed` call.
        closed_actions: Arc<Mutex<Vec<HandlerAction>>>,
        /// Actions returned (and drained) by the next `on_error` call.
        error_actions: Arc<Mutex<Vec<HandlerAction>>>,
        /// Actions returned (and drained) by the next `on_reconnect_exhausted` call.
        exhausted_actions: Arc<Mutex<Vec<HandlerAction>>>,
    }

    impl TestHandler {
        fn log_contains(&self, entry: &str) -> bool {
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

        fn set_text_actions(&self, actions: Vec<HandlerAction>) {
            *self.text_actions.lock().unwrap() = actions;
        }

        fn set_connected_actions(&self, actions: Vec<HandlerAction>) {
            *self.connected_actions.lock().unwrap() = actions;
        }
    }

    impl WebSocketMessageHandler for TestHandler {
        fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
            self.log.lock().unwrap().push(format!("text:{text}"));
            std::mem::take(&mut *self.text_actions.lock().unwrap())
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
            std::mem::take(&mut *self.connected_actions.lock().unwrap())
        }
        fn on_closed(&mut self, reason: &DisconnectReason) -> Vec<HandlerAction> {
            self.log.lock().unwrap().push(format!("closed:{reason:?}"));
            std::mem::take(&mut *self.closed_actions.lock().unwrap())
        }
        fn on_disconnected(&mut self) {
            self.log.lock().unwrap().push("disconnected".into());
        }
        fn on_error(&mut self, error: &Error) -> Vec<HandlerAction> {
            self.log.lock().unwrap().push(format!("error:{error}"));
            std::mem::take(&mut *self.error_actions.lock().unwrap())
        }
        fn on_reconnect_exhausted(&mut self) -> Vec<HandlerAction> {
            self.log.lock().unwrap().push("exhausted".into());
            std::mem::take(&mut *self.exhausted_actions.lock().unwrap())
        }
        fn redact_trace<'a>(
            &self,
            direction: TraceDirection,
            text: &'a str,
        ) -> Option<std::borrow::Cow<'a, str>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("trace:{direction:?}:{text}"));
            None
        }
    }

    fn config() -> WebSocketConfig {
        WebSocketConfig::builder()
            .initial_backoff(Duration::from_millis(50))
            .build()
            .unwrap()
    }

    fn client(transport: MockTransport, handler: TestHandler) -> WsClient {
        WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .spawn(handler)
    }

    /// Polls `cond` until it holds or the timeout expires.
    async fn wait_until<F: Fn() -> bool>(cond: F, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for: {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn sent_contains(sent: &Arc<Mutex<Vec<Message>>>, pred: impl Fn(&Message) -> bool) -> bool {
        sent.lock().unwrap().iter().any(pred)
    }

    #[tokio::test]
    async fn connect_send_and_receive() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();
        assert!(addr.is_connected().await);
        assert!(handler.log_contains("connected"));

        // outbound
        addr.send_text("hello").await.unwrap();
        assert!(sent_contains(
            &sent,
            |m| matches!(m, Message::Text(t) if t.as_str() == "hello")
        ));

        // inbound
        script
            .unbounded_send(Ok(Message::Text("world".into())))
            .unwrap();
        wait_until(|| handler.log_contains("text:world"), "inbound text").await;
    }

    #[tokio::test]
    async fn traced_messages_pass_the_redaction_hook() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let config = WebSocketConfig::builder()
            .msg_tracing_in(true)
            .msg_tracing_out(true)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(handler.clone());
        addr.connect().await.unwrap();

        addr.send_text("secret").await.unwrap();
        script
            .unbounded_send(Ok(Message::Text("reply".into())))
            .unwrap();
        wait_until(|| handler.log_contains("text:reply"), "inbound text").await;

        assert!(handler.log_contains("trace:Outgoing:secret"));
        assert!(handler.log_contains("trace:Incoming:reply"));
        // The hook only affects the log: the message itself is sent unchanged.
        assert!(sent_contains(
            &sent,
            |m| matches!(m, Message::Text(t) if t.as_str() == "secret")
        ));
    }

    #[tokio::test]
    async fn redaction_hook_is_not_called_without_message_tracing() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        addr.send_text("hello").await.unwrap();
        script
            .unbounded_send(Ok(Message::Text("world".into())))
            .unwrap();
        wait_until(|| handler.log_contains("text:world"), "inbound text").await;

        assert!(
            !handler
                .log
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.starts_with("trace:"))
        );
    }

    #[tokio::test]
    async fn full_send_queue_rejects_further_messages() {
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((blocked_sink(), stream))]);
        let config = WebSocketConfig::builder()
            .max_send_queue(2usize)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(TestHandler::default());
        addr.connect().await.unwrap();

        // The first message is taken by the writer, which then blocks on the socket.
        drop(addr.send_text("in flight"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Two more messages fill the queue.
        drop(addr.send_text("queued 1"));
        drop(addr.send_text("queued 2"));

        let result = addr.send_text("too many").await;

        assert_eq!(result, Err(Error::SendQueueFull));
        // A full queue is not a connection failure.
        assert!(addr.is_connected().await);
    }

    #[tokio::test]
    async fn connect_failure_is_reported_to_caller() {
        let (transport, _) = MockTransport::scripted(vec![Err(Error::WebSocket("refused".into()))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        let result = addr.connect().await;
        assert_eq!(result, Err(Error::WebSocket("refused".into())));
        assert!(!addr.is_connected().await);
        // connect failure must not produce a disconnected callback (edge contract)
        assert_eq!(handler.count("disconnected"), 0);
    }

    #[tokio::test]
    async fn connect_while_connected_succeeds() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = client(transport, TestHandler::default());

        addr.connect().await.unwrap();
        let second = addr.connect().await;

        assert_eq!(second, Ok(()));
        assert_eq!(attempts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn connect_joins_the_attempt_of_connect_on_start() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let config = WebSocketConfig::builder()
            .connect_on_start(true)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(TestHandler::default());

        // The way to wait for the connection of a client that connects on start.
        let result = addr.connect().await;

        assert_eq!(result, Ok(()));
        assert!(addr.is_connected().await);
        assert_eq!(attempts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_connects_get_the_result_of_the_one_attempt() {
        let (transport, attempts) =
            MockTransport::scripted(vec![Err(Error::WebSocket("refused".into()))]);
        let addr = client(transport, TestHandler::default());

        let (first, second) = futures::join!(addr.connect(), addr.connect());

        assert_eq!(first, Err(Error::WebSocket("refused".into())));
        assert_eq!(second, Err(Error::WebSocket("refused".into())));
        assert_eq!(attempts.lock().unwrap().len(), 1);
        drop(addr.disconnect());
    }

    #[tokio::test]
    async fn disconnect_cancels_every_pending_connect() {
        tokio::time::pause();
        let (transport, _) = MockTransport::scripted(vec![]);
        let addr = client(transport.hang_attempts(1), TestHandler::default());

        let first = addr.connect();
        let second = addr.connect();
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(addr.disconnect());

        let first = tokio::time::timeout(Duration::from_secs(1), first).await;
        let second = tokio::time::timeout(Duration::from_secs(1), second).await;
        assert_eq!(first.unwrap(), Err(Error::StateChanged));
        assert_eq!(second.unwrap(), Err(Error::StateChanged));
    }

    #[tokio::test]
    async fn reconnect_while_connecting_starts_a_fresh_attempt() {
        tokio::time::pause();
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();

        let refreshed_url = Arc::new(Mutex::new(None::<String>));
        let provider_url = refreshed_url.clone();
        let addr = WsClient::builder("test", "ws://original:1234", config())
            .unwrap()
            // The attempt to the original address never completes.
            .transport(transport.hang_attempts(1))
            .url_provider(move || provider_url.lock().unwrap().clone())
            .spawn(handler.clone());
        let connect = addr.connect();
        tokio::time::sleep(Duration::from_millis(10)).await;

        // The address changed: do not wait for the running attempt.
        *refreshed_url.lock().unwrap() = Some("ws://refreshed:5678".into());
        addr.reconnect();

        // The pending connect request is answered by the new attempt.
        let result = tokio::time::timeout(Duration::from_secs(1), connect)
            .await
            .expect("Reconnect must replace the running attempt");
        assert_eq!(result, Ok(()));
        assert_eq!(handler.count("connected"), 1);
        let attempts = attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts[0].uri.contains("original:1234"));
        assert!(attempts[1].uri.contains("refreshed:5678"));
    }

    #[tokio::test]
    async fn send_when_disconnected_fails_immediately() {
        let (transport, _) = MockTransport::scripted(vec![]);
        let addr = client(transport, TestHandler::default());

        let result = addr.send_text("nope").await;
        assert_eq!(result, Err(Error::NotConnected));
    }

    #[tokio::test]
    async fn reconnects_after_stream_ends_with_balanced_callbacks() {
        let (sink1, _sent1) = mock_sink(usize::MAX);
        let (script1, stream1) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (_script2, stream2) = scripted_stream();
        let (transport, attempts) =
            MockTransport::scripted(vec![Ok((sink1, stream1)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        // server drops the connection
        drop(script1);
        wait_until(|| handler.count("connected") == 2, "automatic reconnect").await;
        assert_eq!(attempts.lock().unwrap().len(), 2);
        assert_eq!(handler.count("disconnected"), 1);
        assert!(addr.is_connected().await);
    }

    #[tokio::test]
    async fn disconnect_during_reconnect_stops_attempts() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        // connection drops -> reconnect scheduled (50ms backoff)
        drop(script);
        wait_until(|| handler.count("disconnected") == 1, "disconnect callback").await;

        // user disconnects before the timer fires
        addr.disconnect().await;

        // give any (wrongly still armed) timer ample time to fire
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            attempts.lock().unwrap().len(),
            1,
            "no further connect attempts"
        );
        assert!(!addr.is_connected().await);
        assert_eq!(handler.count("disconnected"), 1);
    }

    #[tokio::test]
    async fn graceful_disconnect_sends_close_frame_once() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();
        // Not awaited: the mock server never answers the close frame.
        drop(addr.disconnect());

        wait_until(
            || sent_contains(&sent, |m| matches!(m, Message::Close(_))),
            "close frame written",
        )
        .await;
        assert!(!addr.is_connected().await);
        assert_eq!(handler.count("disconnected"), 1);
    }

    fn sent_close(sent: &Arc<Mutex<Vec<Message>>>, code: u16, reason: &str) -> bool {
        sent_contains(sent, |m| {
            matches!(m, Message::Close(Some(close))
                if u16::from(close.code) == code && close.reason.as_str() == reason)
        })
    }

    #[tokio::test]
    async fn close_message_sends_code_and_reason_without_reconnect() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        // Not awaited: the mock server never answers the close frame.
        drop(addr.close(4000, "going to standby"));

        wait_until(
            || sent_close(&sent, 4000, "going to standby"),
            "close frame written",
        )
        .await;
        assert!(handler.log_contains("closed:ClosedLocally"));
        assert_eq!(handler.count("disconnected"), 1);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(attempts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn close_message_rejects_invalid_code_and_long_reason() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = client(transport, TestHandler::default());
        addr.connect().await.unwrap();

        // 1006 (abnormal closure) must never be sent in a close frame
        let result = addr.close(1006, "").await;
        assert!(matches!(result, Err(Error::InvalidRequest(_))));
        let result = addr.close(1000, "x".repeat(124)).await;
        assert!(matches!(result, Err(Error::InvalidRequest(_))));

        // the connection is left untouched
        assert!(addr.is_connected().await);
        assert!(!sent_contains(&sent, |m| matches!(m, Message::Close(_))));
    }

    #[tokio::test]
    async fn close_action_sends_code_and_reason() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        handler.set_text_actions(vec![HandlerAction::Close {
            code: 1003,
            reason: "binary not supported".into(),
            reconnect: false,
        }]);
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        script
            .unbounded_send(Ok(Message::Text("trigger".into())))
            .unwrap();

        wait_until(
            || sent_close(&sent, 1003, "binary not supported"),
            "close frame written",
        )
        .await;
        assert!(!addr.is_connected().await);
    }

    #[tokio::test]
    async fn close_with_reconnect_establishes_a_new_connection_after_the_backoff() {
        let (sink1, sent1) = mock_sink(usize::MAX);
        let (_script1, stream1) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (_script2, stream2) = scripted_stream();
        let (transport, attempts) =
            MockTransport::scripted(vec![Ok((sink1, stream1)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        // Not awaited: the mock server never answers the close frame.
        drop(addr.close_and_reconnect(1002, "unexpected message"));

        wait_until(
            || sent_close(&sent1, 1002, "unexpected message"),
            "close frame written",
        )
        .await;
        // not immediately: the reconnect waits for the backoff delay
        assert_eq!(attempts.lock().unwrap().len(), 1);
        wait_until(|| handler.count("connected") == 2, "reconnected").await;
        assert_eq!(handler.count("disconnected"), 1);
    }

    #[tokio::test]
    async fn invalid_close_action_falls_back_to_a_normal_closure() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        handler.set_text_actions(vec![HandlerAction::Close {
            code: 1005,
            reason: String::new(),
            reconnect: false,
        }]);
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        script
            .unbounded_send(Ok(Message::Text("trigger".into())))
            .unwrap();

        wait_until(|| sent_close(&sent, 1000, ""), "close frame written").await;
        assert!(!addr.is_connected().await);
    }

    #[tokio::test]
    async fn server_close_code_is_reported_before_disconnected() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        script
            .unbounded_send(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::from(4001),
                reason: "session expired".into(),
            }))))
            .unwrap();

        wait_until(|| handler.count("disconnected") == 1, "disconnected").await;
        let log = handler.log.lock().unwrap();
        let closed = log
            .iter()
            .position(|e| {
                e == &format!(
                    "closed:{:?}",
                    DisconnectReason::ClosedByServer {
                        code: Some(4001),
                        reason: "session expired".into()
                    }
                )
            })
            .expect("close reason reported");
        assert_eq!(log[closed + 1], "disconnected");
    }

    #[tokio::test]
    async fn write_failure_triggers_reconnect() {
        let (sink1, _sent1) = mock_sink(0); // first write fails immediately
        let (_script1, stream1) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (_script2, stream2) = scripted_stream();
        let (transport, attempts) =
            MockTransport::scripted(vec![Ok((sink1, stream1)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        let result = addr.send_text("boom").await;
        assert!(matches!(result, Err(Error::SendFailed(_))));

        wait_until(
            || handler.count("connected") == 2,
            "reconnect after write failure",
        )
        .await;
        assert_eq!(attempts.lock().unwrap().len(), 2);
    }

    // ========================================================================
    // HandlerAction execution
    // ========================================================================

    #[tokio::test]
    async fn text_reply_actions_are_sent_in_order() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        handler.set_text_actions(vec![
            HandlerAction::SendText("reply-1".into()),
            HandlerAction::SendBinary(Bytes::from_static(b"\x02")),
            HandlerAction::SendText("reply-2".into()),
        ]);
        script
            .unbounded_send(Ok(Message::Text("trigger".into())))
            .unwrap();

        wait_until(
            || sent.lock().unwrap().len() == 3,
            "all reply actions written",
        )
        .await;
        let sent = sent.lock().unwrap();
        assert!(matches!(&sent[0], Message::Text(t) if t.as_str() == "reply-1"));
        assert!(matches!(&sent[1], Message::Binary(b) if b.as_ref() == b"\x02"));
        assert!(matches!(&sent[2], Message::Text(t) if t.as_str() == "reply-2"));
    }

    #[tokio::test]
    async fn on_connected_actions_are_sent_on_the_new_connection() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        handler.set_connected_actions(vec![HandlerAction::SendText("hello-server".into())]);
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        wait_until(
            || {
                sent_contains(
                    &sent,
                    |m| matches!(m, Message::Text(t) if t.as_str() == "hello-server"),
                )
            },
            "on_connected action written",
        )
        .await;
    }

    #[tokio::test]
    async fn disconnect_action_closes_without_reconnect() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        // fatal message: disconnect, and a send action after it must be dropped
        handler.set_text_actions(vec![
            HandlerAction::Disconnect,
            HandlerAction::SendText("after-disconnect".into()),
        ]);
        script
            .unbounded_send(Ok(Message::Text("fatal".into())))
            .unwrap();

        wait_until(|| handler.count("disconnected") == 1, "disconnected").await;
        assert!(!addr.is_connected().await);

        // no reconnect attempt, close frame sent, dropped frame not sent
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts.lock().unwrap().len(), 1);
        assert!(sent_contains(&sent, |m| matches!(m, Message::Close(_))));
        assert!(!sent_contains(
            &sent,
            |m| matches!(m, Message::Text(t) if t.as_str() == "after-disconnect")
        ));
    }

    #[tokio::test]
    async fn reconnect_action_establishes_a_fresh_connection() {
        let (sink1, sent1) = mock_sink(usize::MAX);
        let (script1, stream1) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (_script2, stream2) = scripted_stream();
        let (transport, attempts) =
            MockTransport::scripted(vec![Ok((sink1, stream1)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();

        handler.set_text_actions(vec![HandlerAction::Reconnect]);
        script1
            .unbounded_send(Ok(Message::Text("bounce".into())))
            .unwrap();

        wait_until(|| handler.count("connected") == 2, "fresh connection").await;
        assert_eq!(attempts.lock().unwrap().len(), 2);
        assert_eq!(handler.count("disconnected"), 1);
        // old connection was closed gracefully
        assert!(sent_contains(&sent1, |m| matches!(m, Message::Close(_))));
        assert!(addr.is_connected().await);
    }

    // ========================================================================
    // Reconnect message
    // ========================================================================

    #[tokio::test]
    async fn reconnect_message_bounces_the_connection() {
        let (sink1, sent1) = mock_sink(usize::MAX);
        let (_script1, stream1) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (_script2, stream2) = scripted_stream();
        let (transport, attempts) =
            MockTransport::scripted(vec![Ok((sink1, stream1)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());

        addr.connect().await.unwrap();
        addr.reconnect();

        wait_until(|| handler.count("connected") == 2, "fresh connection").await;
        assert_eq!(attempts.lock().unwrap().len(), 2);
        assert_eq!(handler.count("disconnected"), 1);
        assert!(sent_contains(&sent1, |m| matches!(m, Message::Close(_))));
        assert!(addr.is_connected().await);
    }

    // ========================================================================
    // Maximum reconnection attempts
    // ========================================================================

    #[tokio::test]
    async fn reconnect_exhausted_after_attempt_cap() {
        let (transport, attempts) = MockTransport::scripted(vec![]); // every attempt fails
        let handler = TestHandler::default();
        let config = WebSocketConfig::builder()
            .initial_backoff(Duration::from_millis(20))
            .max_reconnect_attempts(1u32)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(handler.clone());

        let result = addr.connect().await;
        assert!(result.is_err());

        wait_until(|| handler.count("exhausted") == 1, "exhausted callback").await;

        // no further attempts: initial + 1 reconnect
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts.lock().unwrap().len(), 2);
        assert!(!addr.is_connected().await);
    }

    // ========================================================================
    // Per-attempt URL refresh
    // ========================================================================

    #[tokio::test]
    async fn url_provider_is_used_per_attempt() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![
            Err(Error::WebSocket("refused".into())),
            Ok((sink, stream)),
        ]);
        let handler = TestHandler::default();

        let refreshed_url = Arc::new(Mutex::new(None::<String>));
        let provider_url = refreshed_url.clone();
        let addr = WsClient::builder("test", "ws://original:1234", config())
            .unwrap()
            .transport(transport)
            .url_provider(move || provider_url.lock().unwrap().clone())
            .spawn(handler.clone());

        let result = addr.connect().await;
        assert!(result.is_err());

        // refresh the URL before the retry fires
        *refreshed_url.lock().unwrap() = Some("ws://refreshed:5678".into());
        wait_until(|| handler.count("connected") == 1, "reconnected").await;

        let attempts = attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts[0].uri.contains("original:1234"));
        assert!(attempts[1].uri.contains("refreshed:5678"));
    }

    #[tokio::test]
    async fn url_refresh_keeps_all_values_of_a_header() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let mut request = "ws://original:1234".into_client_request().unwrap();
        for protocol in ["v2", "v1"] {
            request
                .headers_mut()
                .append("sec-websocket-protocol", protocol.parse().unwrap());
        }

        let addr = WsClient::builder("test", request, config())
            .unwrap()
            .transport(transport)
            .url_provider(|| Some("ws://refreshed:5678".into()))
            .spawn(TestHandler::default());
        addr.connect().await.unwrap();

        let attempts = attempts.lock().unwrap();
        assert!(attempts[0].uri.contains("refreshed:5678"));
        let protocols: Vec<_> = attempts[0]
            .headers
            .get_all("sec-websocket-protocol")
            .iter()
            .collect();
        assert_eq!(protocols, ["v2", "v1"]);
        assert_eq!(attempts[0].headers.get_all("host").iter().count(), 1);
    }

    #[tokio::test]
    async fn invalid_provider_url_fails_the_attempt() {
        let (transport, attempts) = MockTransport::scripted(vec![]);
        let handler = TestHandler::default();
        let addr = WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .url_provider(|| Some("not a valid url".into()))
            .spawn(handler.clone());

        let result = addr.connect().await;
        assert!(matches!(result, Err(Error::InvalidRequest(_))));
        // the transport was never called with the invalid request
        assert!(attempts.lock().unwrap().is_empty());
    }

    /// Creates a client for `url` without starting it.
    fn new_client(url: &str) -> Result<WsClientBuilder, Error> {
        WsClient::builder("test", url, config())
    }

    #[test]
    fn new_rejects_a_url_that_is_not_a_websocket_url() {
        for url in [
            "http://example.com/ws",
            "https://example.com/ws",
            "ftp://example.com",
        ] {
            assert!(
                matches!(new_client(url), Err(Error::InvalidRequest(_))),
                "{url} can never be connected"
            );
        }
        assert!(new_client("ws://example.com/ws").is_ok());
    }

    #[cfg(any(feature = "native-tls", feature = "rustls-platform-verifier"))]
    #[test]
    fn new_accepts_wss_with_a_tls_backend() {
        assert!(new_client("wss://example.com/ws").is_ok());
    }

    #[cfg(not(any(feature = "native-tls", feature = "rustls-platform-verifier")))]
    #[test]
    fn new_rejects_wss_without_a_tls_backend() {
        assert!(
            matches!(
                new_client("wss://example.com/ws"),
                Err(Error::InvalidRequest(_))
            ),
            "wss:// can never be connected without a TLS backend"
        );
    }

    #[tokio::test]
    async fn provider_url_that_is_not_a_websocket_url_fails_the_attempt() {
        let (transport, attempts) = MockTransport::scripted(vec![]);
        let addr = WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .url_provider(|| Some("http://localhost".into()))
            .spawn(TestHandler::default());

        let result = addr.connect().await;
        assert!(matches!(result, Err(Error::InvalidRequest(_))));
        // the transport was never called with the unusable request
        assert!(attempts.lock().unwrap().is_empty());
        drop(addr.disconnect());
    }

    // ========================================================================
    // Frame/message size limits
    // ========================================================================

    #[tokio::test]
    async fn frame_size_limits_are_passed_to_the_transport() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let config = WebSocketConfig::builder()
            .max_message_size(262_144usize)
            .max_frame_size(65_536usize)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(TestHandler::default());

        addr.connect().await.unwrap();

        let attempts = attempts.lock().unwrap();
        assert_eq!(
            attempts[0].options.ws_config.max_message_size,
            Some(262_144)
        );
        assert_eq!(attempts[0].options.ws_config.max_frame_size, Some(65_536));
    }

    #[cfg(any(feature = "native-tls", feature = "rustls-platform-verifier"))]
    #[tokio::test]
    async fn danger_accept_invalid_certs_is_passed_to_the_transport() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let config = WebSocketConfig::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "wss://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(TestHandler::default());

        addr.connect().await.unwrap();

        let attempts = attempts.lock().unwrap();
        // A dedicated connector without verification replaces the transport default.
        // Deprecated for the lack of post-quantum algorithms: of no concern here.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        assert!(attempts[0].options.tls.connector().unwrap().is_some());
    }

    #[tokio::test]
    async fn default_config_keeps_transport_size_defaults() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = client(transport, TestHandler::default());

        addr.connect().await.unwrap();

        let attempts = attempts.lock().unwrap();
        let defaults = WsProtocolConfig::default();
        assert_eq!(
            attempts[0].options.ws_config.max_message_size,
            defaults.max_message_size
        );
        assert_eq!(
            attempts[0].options.ws_config.max_frame_size,
            defaults.max_frame_size
        );
        // A connector with the defaults of the backend: system roots, full
        // verification. It is built once and reused for every attempt.
        #[cfg(feature = "native-tls")]
        assert!(attempts[0].options.tls.connector().unwrap().is_some());
    }

    // ------------------------------------------------------------------
    // Connection teardown
    //
    // These tests run with a paused clock: timeouts elapse without waiting, and a
    // future that never resolves fails the test instead of hanging it.
    // ------------------------------------------------------------------

    fn is_close(msg: &Message) -> bool {
        matches!(msg, Message::Close(_))
    }

    #[tokio::test]
    async fn disconnect_with_a_stalled_writer_fails_pending_sends_and_drops_the_connection() {
        tokio::time::pause();
        let (sink, sink_dropped) = track_sink(blocked_sink());
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = client(transport, TestHandler::default());
        addr.connect().await.unwrap();

        // The socket does not take any data: one message is stuck in the writer, one
        // waits in the queue.
        let in_flight = addr.send_text("in flight");
        let queued = addr.send_text("queued");
        tokio::time::sleep(Duration::from_millis(10)).await;

        drop(addr.disconnect());

        let in_flight = tokio::time::timeout(Duration::from_secs(60), in_flight)
            .await
            .expect("the in-flight send must not hang after a disconnect");
        let queued = tokio::time::timeout(Duration::from_secs(60), queued)
            .await
            .expect("the queued send must not hang after a disconnect");
        assert_eq!(in_flight, Err(Error::NotConnected));
        assert_eq!(queued, Err(Error::NotConnected));
        assert!(
            sink_dropped.load(SeqCst),
            "the stalled connection must be dropped"
        );
    }

    #[tokio::test]
    async fn keep_alive_timeout_aborts_a_stalled_writer() {
        tokio::time::pause();
        let (sink1, sink1_dropped) = track_sink(blocked_sink());
        let (_script1, stream1) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (_script2, stream2) = scripted_stream();
        let (transport, _) =
            MockTransport::scripted(vec![Ok((sink1, stream1)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let config = WebSocketConfig::builder()
            .ping_interval(Duration::from_secs(1))
            .max_missed_pongs(1u32)
            .initial_backoff(Duration::from_millis(50))
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(handler.clone());
        addr.connect().await.unwrap();
        let pending = addr.send_text("stuck");

        // The silent server is dropped after 2 s; the client reconnects.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(handler.log_contains("closed:KeepAliveTimeout"));
        assert_eq!(handler.count("connected"), 2);

        let pending = tokio::time::timeout(Duration::from_millis(100), pending)
            .await
            .expect("a send on the dropped connection must not hang");
        assert_eq!(pending, Err(Error::NotConnected));
        assert!(
            sink1_dropped.load(SeqCst),
            "the dead connection must be dropped"
        );
    }

    #[tokio::test]
    async fn local_close_keeps_the_connection_until_the_server_closes() {
        tokio::time::pause();
        let (sink, sent) = mock_sink(usize::MAX);
        let (sink, sink_dropped) = track_sink(sink);
        let (script, stream) = scripted_stream();
        let (stream, stream_dropped) = track_stream(stream);
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = client(transport, TestHandler::default());
        addr.connect().await.unwrap();

        drop(addr.disconnect());
        tokio::time::sleep(Duration::from_millis(100)).await;

        // The close frame is out, the reply of the server is not in yet.
        assert!(sent_contains(&sent, is_close));
        assert!(
            !stream_dropped.load(SeqCst),
            "the client must keep reading until the server closed"
        );

        // The server answers the close frame and closes the connection.
        script.unbounded_send(Ok(Message::Close(None))).unwrap();
        drop(script);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(stream_dropped.load(SeqCst));
        assert!(sink_dropped.load(SeqCst));
    }

    #[tokio::test]
    async fn disconnect_resolves_when_the_connection_is_closed() {
        tokio::time::pause();
        let (sink, sent) = mock_sink(usize::MAX);
        let (sink, sink_dropped) = track_sink(sink);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = client(transport, TestHandler::default());
        addr.connect().await.unwrap();

        let disconnect = addr.disconnect();
        tokio::pin!(disconnect);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut disconnect)
                .await
                .is_err(),
            "Disconnect must not resolve before the server closed"
        );
        assert!(sent_contains(&sent, is_close));
        // The client is disconnected right away, only the socket lingers.
        assert!(!addr.is_connected().await);

        script.unbounded_send(Ok(Message::Close(None))).unwrap();
        drop(script);
        tokio::time::timeout(Duration::from_secs(1), disconnect)
            .await
            .expect("Disconnect must resolve once the server closed");
        assert!(sink_dropped.load(SeqCst));
    }

    #[tokio::test]
    async fn disconnected_client_stops_when_dropped_despite_a_stalled_writer() {
        tokio::time::pause();
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((blocked_sink(), stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();
        drop(addr.send_text("stuck"));
        tokio::time::sleep(Duration::from_millis(10)).await;

        drop(addr.disconnect());
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(addr);
        tokio::time::sleep(Duration::from_secs(60)).await;

        // The driver owns the second reference to the handler's log.
        assert_eq!(
            Arc::strong_count(&handler.log),
            1,
            "the driver must stop: nothing may keep it alive"
        );
    }

    // ------------------------------------------------------------------
    // Client lifecycle
    // ------------------------------------------------------------------

    /// Whether the driver is gone: it owns the second reference to the handler's log.
    fn client_stopped(handler: &TestHandler) -> bool {
        Arc::strong_count(&handler.log) == 1
    }

    #[tokio::test]
    async fn dropping_the_last_handle_closes_a_connected_client() {
        tokio::time::pause();
        let (sink, sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        drop(addr);
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            client_stopped(&handler),
            "a client nobody can reach anymore must not stay connected"
        );
        // The connection is closed gracefully, with the usual callbacks.
        assert!(sent_contains(&sent, is_close));
        assert!(handler.log_contains("closed:ClosedLocally"));
        assert_eq!(handler.count("disconnected"), 1);
    }

    #[tokio::test]
    async fn dropping_the_last_handle_stops_a_reconnecting_client() {
        tokio::time::pause();
        // Every connection attempt fails.
        let (transport, attempts) = MockTransport::scripted(vec![]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        assert!(addr.connect().await.is_err());

        drop(addr);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let attempts_at_drop = attempts.lock().unwrap().len();
        tokio::time::sleep(Duration::from_secs(60)).await;

        assert!(
            client_stopped(&handler),
            "a client nobody can reach anymore must not keep reconnecting"
        );
        assert_eq!(attempts.lock().unwrap().len(), attempts_at_drop);
    }

    #[tokio::test]
    async fn dropping_the_last_handle_stops_an_idle_client() {
        let (transport, _) = MockTransport::scripted(vec![]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        assert!(!addr.is_connected().await);

        drop(addr);
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(client_stopped(&handler));
        assert_eq!(handler.count("disconnected"), 0);
    }

    #[tokio::test]
    async fn another_handle_keeps_the_client_running() {
        tokio::time::pause();
        let (sink, sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        let other = addr.clone();
        drop(addr);
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(!client_stopped(&handler));
        other.send_text("still here").await.unwrap();
        assert!(sent_contains(
            &sent,
            |m| matches!(m, Message::Text(t) if t.as_str() == "still here")
        ));

        drop(other);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(client_stopped(&handler));
    }

    #[tokio::test]
    async fn stop_closes_the_connection_and_stops_the_client() {
        tokio::time::pause();
        let (sink, sent) = mock_sink(usize::MAX);
        let (sink, sink_dropped) = track_sink(sink);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        let stop = addr.stop();
        tokio::pin!(stop);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut stop)
                .await
                .is_err(),
            "Stop must not resolve before the server closed"
        );
        // The driver is gone, although a handle of it still exists.
        assert!(client_stopped(&handler));
        assert!(sent_contains(&sent, is_close));
        assert!(handler.log_contains("closed:ClosedLocally"));
        assert_eq!(handler.count("disconnected"), 1);
        assert_eq!(addr.connect().await, Err(Error::Stopped));

        // The close handshake completes without the driver.
        script.unbounded_send(Ok(Message::Close(None))).unwrap();
        drop(script);
        tokio::time::timeout(Duration::from_secs(1), stop)
            .await
            .expect("Stop must resolve once the server closed");
        assert!(sink_dropped.load(SeqCst));
    }

    #[tokio::test]
    async fn stop_ends_a_reconnecting_client() {
        tokio::time::pause();
        let (transport, attempts) = MockTransport::scripted(vec![]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        assert!(addr.connect().await.is_err());

        addr.stop().await;
        let attempts_at_stop = attempts.lock().unwrap().len();
        tokio::time::sleep(Duration::from_secs(60)).await;

        assert!(client_stopped(&handler));
        assert_eq!(attempts.lock().unwrap().len(), attempts_at_stop);
    }

    // ------------------------------------------------------------------
    // Actions of on_error, on_closed and on_reconnect_exhausted
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn disconnect_from_on_error_stops_reconnecting() {
        tokio::time::pause();
        let (transport, attempts) = MockTransport::scripted(vec![Err(Error::Http { status: 401 })]);
        let handler = TestHandler::default();
        // Retrying with rejected credentials is pointless.
        *handler.error_actions.lock().unwrap() = vec![HandlerAction::Disconnect];
        let addr = client(transport, handler.clone());

        let result = addr.connect().await;
        tokio::time::sleep(Duration::from_secs(60)).await;

        assert_eq!(result, Err(Error::Http { status: 401 }));
        assert_eq!(
            attempts.lock().unwrap().len(),
            1,
            "the scheduled reconnect must be cancelled"
        );
        assert_eq!(handler.count("exhausted"), 0);
        // The client is usable: a new request connects again.
        assert!(addr.connect().await.is_err());
        assert_eq!(attempts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn disconnect_from_on_closed_stops_reconnecting_after_a_server_close() {
        tokio::time::pause();
        let (sink, _sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        *handler.closed_actions.lock().unwrap() = vec![HandlerAction::Disconnect];
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        // An application status that means "do not come back".
        script
            .unbounded_send(Ok(Message::Close(Some(CloseFrame {
                code: CloseCode::from(4001),
                reason: "access revoked".into(),
            }))))
            .unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;

        assert!(handler.log_contains(
            "closed:ClosedByServer { code: Some(4001), reason: \"access revoked\" }"
        ));
        assert_eq!(handler.count("disconnected"), 1);
        assert_eq!(attempts.lock().unwrap().len(), 1, "no reconnect");
        assert!(!addr.is_connected().await);
    }

    #[tokio::test]
    async fn reconnect_from_on_reconnect_exhausted_starts_a_fresh_sequence() {
        tokio::time::pause();
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![
            Err(Error::WebSocket("refused".into())),
            Err(Error::WebSocket("refused".into())),
            Ok((sink, stream)),
        ]);
        let handler = TestHandler::default();
        *handler.exhausted_actions.lock().unwrap() = vec![HandlerAction::Reconnect];
        let config = WebSocketConfig::builder()
            .max_reconnect_attempts(1u32)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(handler.clone());

        assert!(addr.connect().await.is_err());
        tokio::time::sleep(Duration::from_secs(10)).await;

        // Initial attempt and one retry failed: exhausted, then the handler's retry.
        assert_eq!(handler.count("exhausted"), 1);
        assert_eq!(attempts.lock().unwrap().len(), 3);
        assert!(addr.is_connected().await);
    }

    #[tokio::test]
    async fn send_actions_without_a_connection_are_dropped() {
        tokio::time::pause();
        let (transport, attempts) =
            MockTransport::scripted(vec![Err(Error::WebSocket("refused".into()))]);
        let handler = TestHandler::default();
        *handler.error_actions.lock().unwrap() =
            vec![HandlerAction::SendText("nobody to send to".into())];
        let addr = client(transport, handler.clone());

        assert!(addr.connect().await.is_err());
        tokio::time::sleep(Duration::from_millis(10)).await;

        // The reconnect policy is not affected: the client keeps retrying.
        assert_eq!(attempts.lock().unwrap().len(), 1);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(attempts.lock().unwrap().len() > 1);
        assert!(!addr.is_connected().await);
        drop(addr.disconnect());
    }

    #[tokio::test]
    async fn actions_of_a_stopping_client_are_ignored() {
        tokio::time::pause();
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        // The handler always wants a new connection when one closes.
        *handler.closed_actions.lock().unwrap() = vec![HandlerAction::Reconnect];
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        drop(addr);
        tokio::time::sleep(Duration::from_secs(60)).await;

        assert!(handler.log_contains("closed:ClosedLocally"));
        assert!(client_stopped(&handler));
        assert_eq!(
            attempts.lock().unwrap().len(),
            1,
            "a stopped client stays stopped"
        );
    }

    // ------------------------------------------------------------------
    // Classification of a lost connection
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn write_failure_is_reported_with_the_kind_of_the_io_error() {
        let (sink, _sent) = failing_sink(0, broken_pipe);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let addr = client(transport, handler.clone());
        addr.connect().await.unwrap();

        // The message itself fails with `SendFailed` ...
        let result = addr.send_text("lost").await;
        assert!(matches!(result, Err(Error::SendFailed(_))));

        // ... the connection ends with the classified error of the socket.
        wait_until(|| handler.count("disconnected") == 1, "disconnected").await;
        let log = handler.log.lock().unwrap();
        assert!(
            log.iter()
                .any(|e| e.starts_with("closed:Error(Io { kind: BrokenPipe")),
            "{log:?}"
        );
        drop(log);
        drop(addr.disconnect());
    }

    // ------------------------------------------------------------------
    // Logging
    // ------------------------------------------------------------------

    /// The log lines that contain `needle`.
    fn logged(needle: &str) -> Vec<String> {
        captured_logs()
            .into_iter()
            .filter(|line| line.contains(needle))
            .collect()
    }

    /// Message contents are only logged by message tracing, which the handler can
    /// redact. No other log line may contain them, at any level.
    #[tokio::test]
    async fn message_contents_are_not_logged() {
        captured_logs(); // install the logger
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        handler.set_text_actions(vec![
            HandlerAction::SendText("secret-reply-4711".into()),
            HandlerAction::SendBinary(Bytes::from_static(b"\x01\x02\x03\x04\x05\x06\x07")),
        ]);
        let addr = WsClient::builder("log-contents", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .spawn(handler.clone());
        addr.connect().await.unwrap();

        script
            .unbounded_send(Ok(Message::Text("secret-inbound-4711".into())))
            .unwrap();
        script
            .unbounded_send(Ok(Message::Binary(Bytes::from_static(
                b"\x11\x12\x13\x14\x15\x16\x17",
            ))))
            .unwrap();
        addr.send_text("secret-outbound-4711").await.unwrap();
        wait_until(|| sent.lock().unwrap().len() == 3, "all frames sent").await;
        wait_until(|| handler.log_contains("binary:7"), "binary received").await;

        // The trace level was logged ...
        assert!(!logged("[log-contents] Executing effect").is_empty());
        assert!(!logged("[log-contents] Executing handler action").is_empty());
        // ... without the contents of the messages.
        assert_eq!(logged("secret-inbound-4711"), Vec::<String>::new());
        assert_eq!(logged("secret-reply-4711"), Vec::<String>::new());
        assert_eq!(logged("secret-outbound-4711"), Vec::<String>::new());
        // Binary payloads as Debug print them.
        assert_eq!(logged("\\x11\\x12\\x13"), Vec::<String>::new());
        assert_eq!(logged("\\x01\\x02\\x03"), Vec::<String>::new());
        drop(addr.disconnect());
    }

    /// A URL can carry credentials: as user info, or as a token in the query.
    #[tokio::test]
    async fn url_secrets_are_not_logged() {
        captured_logs(); // install the logger
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, attempts) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let addr = WsClient::builder("log-url", "ws://original:1234", config())
            .unwrap()
            .transport(transport)
            .url_provider(|| {
                Some("ws://user:password-4711@refreshed:5678/socket?token=token-4711".into())
            })
            .spawn(TestHandler::default());
        addr.connect().await.unwrap();

        // The secrets are used for the connection ...
        assert!(attempts.lock().unwrap()[0].uri.contains("token-4711"));
        // ... but only the target is logged.
        assert!(!logged("refreshed:5678/socket").is_empty());
        assert_eq!(logged("token-4711"), Vec::<String>::new());
        assert_eq!(logged("password-4711"), Vec::<String>::new());
        drop(addr.disconnect());
    }

    /// The error of an invalid URL reaches the caller, `on_error` and the log.
    #[tokio::test]
    async fn url_secrets_are_not_part_of_an_error() {
        captured_logs(); // install the logger
        let (transport, _) = MockTransport::scripted(vec![]);
        let addr = WsClient::builder("log-error", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .url_provider(|| Some("not a url/socket?token=token-4712".into()))
            .spawn(TestHandler::default());

        let error = addr.connect().await.unwrap_err();

        assert!(matches!(error, Error::InvalidRequest(_)));
        assert!(!error.to_string().contains("token-4712"), "{error}");
        assert_eq!(logged("token-4712"), Vec::<String>::new());
        drop(addr.disconnect());
    }

    // ------------------------------------------------------------------
    // Keep-alive on a busy connection
    // ------------------------------------------------------------------

    /// A ping must not wait behind the messages of the application: on a slow
    /// connection with a backlog, it would reach the server too late to be answered
    /// in time, and a working connection would be dropped.
    #[tokio::test]
    async fn keep_alive_ping_does_not_wait_behind_queued_messages() {
        tokio::time::pause();
        // The connection takes 100 ms per message.
        let (sink, sent) = slow_sink(Duration::from_millis(100));
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let config = WebSocketConfig::builder()
            .ping_interval(Duration::from_secs(1))
            .max_missed_pongs(10u32)
            .build()
            .unwrap();
        let addr = WsClient::builder("test", "ws://localhost", config)
            .unwrap()
            .transport(transport)
            .spawn(TestHandler::default());
        addr.connect().await.unwrap();

        // A backlog of 5 seconds.
        for i in 0..50 {
            drop(addr.send_text(format!("message {i}")));
        }
        // The first ping is due after 1 second, with 40 messages still waiting.
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let sent = sent.lock().unwrap();
        let ping = sent.iter().position(|m| matches!(m, Message::Ping(_)));
        assert!(
            ping.is_some_and(|position| position <= 11),
            "the ping must be written as soon as the message in flight is out, \
             ping at {ping:?} of {} written messages",
            sent.len()
        );
        // The messages of the application keep their order.
        let texts: Vec<_> = sent
            .iter()
            .filter_map(|m| match m {
                Message::Text(text) => Some(text.as_str().to_owned()),
                _ => None,
            })
            .collect();
        let expected: Vec<_> = (0..texts.len()).map(|i| format!("message {i}")).collect();
        assert_eq!(texts, expected);
    }

    // ------------------------------------------------------------------
    // Write timeout
    // ------------------------------------------------------------------

    /// A server that keeps sending but does not read anymore: the socket takes no
    /// data, and every received frame tells the keep-alive that the server is alive.
    async fn client_of_a_server_that_does_not_read(
        write_timeout: Option<Duration>,
    ) -> (
        WsClient,
        TestHandler,
        impl Future<Output = Result<(), Error>>,
    ) {
        let (script, stream) = scripted_stream();
        let (sink2, _sent2) = mock_sink(usize::MAX);
        let (script2, stream2) = scripted_stream();
        let (transport, _) =
            MockTransport::scripted(vec![Ok((blocked_sink(), stream)), Ok((sink2, stream2))]);
        let handler = TestHandler::default();
        let mut config = WebSocketConfig::builder()
            .ping_interval(Duration::from_secs(1))
            .initial_backoff(Duration::from_millis(50));
        if let Some(limit) = write_timeout {
            config = config.write_timeout(limit);
        }
        let addr = WsClient::builder("test", "ws://localhost", config.build().unwrap())
            .unwrap()
            .transport(transport)
            .spawn(handler.clone());
        addr.connect().await.unwrap();

        // The server sends an event twice a second, for as long as it is connected.
        tokio::spawn(async move {
            while script
                .unbounded_send(Ok(Message::Binary(Bytes::from_static(b"event"))))
                .is_ok()
            {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            // The second connection stays open.
            let _script2 = script2;
            std::future::pending::<()>().await;
        });
        let pending = addr.send_text("stuck");
        (addr, handler, pending)
    }

    #[tokio::test]
    async fn write_timeout_drops_a_connection_that_takes_no_data() {
        tokio::time::pause();
        let limit = Duration::from_secs(10);
        let (addr, handler, pending) = client_of_a_server_that_does_not_read(Some(limit)).await;

        tokio::time::sleep(limit + Duration::from_secs(1)).await;

        // The message is answered, the connection is replaced.
        let result = tokio::time::timeout(Duration::from_millis(100), pending)
            .await
            .expect("the send must not hang");
        assert!(matches!(result, Err(Error::SendFailed(_))));
        assert!(handler.log_contains("error:Write timeout"));
        assert!(handler.log_contains("closed:Error(WriteTimeout)"));
        assert_eq!(handler.count("connected"), 2);
        assert!(addr.is_connected().await);
    }

    /// The same server without a write timeout, as a reference: nothing ends the
    /// connection, because the keep-alive sees a server that is alive.
    #[tokio::test]
    async fn without_a_write_timeout_a_server_that_does_not_read_is_not_noticed() {
        tokio::time::pause();
        let (addr, handler, pending) = client_of_a_server_that_does_not_read(None).await;

        tokio::time::sleep(Duration::from_secs(600)).await;

        assert_eq!(handler.count("connected"), 1);
        assert_eq!(handler.count("disconnected"), 0);
        assert!(addr.is_connected().await);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), pending)
                .await
                .is_err(),
            "the send is still waiting"
        );
    }

    // ------------------------------------------------------------------
    // Event stream
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn event_stream_reports_what_a_handler_is_called_with() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let (addr, mut events) = WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .spawn_events();

        addr.connect().await.unwrap();
        script
            .unbounded_send(Ok(Message::Text("world".into())))
            .unwrap();
        assert_eq!(events.recv().await, Some(WsEvent::Connected));
        assert_eq!(events.recv().await, Some(WsEvent::Text("world".into())));

        addr.stop().await;
        assert_eq!(
            events.recv().await,
            Some(WsEvent::Closed(DisconnectReason::ClosedLocally))
        );
        assert_eq!(events.recv().await, Some(WsEvent::Disconnected));
        // The stream ends with the client.
        assert_eq!(events.recv().await, None);
    }

    #[tokio::test]
    async fn full_event_stream_stops_reading_the_connection() {
        const MESSAGES: usize = 500;
        let (sink, _sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        // Counts the messages the client took from the connection.
        let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = read.clone();
        let stream = futures::StreamExt::inspect(stream, move |_| {
            counter.fetch_add(1, SeqCst);
        });
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, Box::pin(stream)))]);
        let (addr, mut events) = WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .spawn_events();
        addr.connect().await.unwrap();

        for i in 0..MESSAGES {
            script
                .unbounded_send(Ok(Message::Text(i.to_string().into())))
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Nobody takes the events: most messages are still on the connection.
        assert!(
            read.load(SeqCst) < MESSAGES / 2,
            "read {} messages",
            read.load(SeqCst)
        );
        // A request is still answered.
        assert!(addr.is_connected().await);

        // Every message arrives once its predecessors are taken, in order.
        assert_eq!(events.recv().await, Some(WsEvent::Connected));
        for i in 0..MESSAGES {
            assert_eq!(events.recv().await, Some(WsEvent::Text(i.to_string())));
        }
    }

    #[tokio::test]
    async fn dropped_event_stream_does_not_stop_the_client() {
        let (sink, sent) = mock_sink(usize::MAX);
        let (script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let (addr, events) = WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .spawn_events();
        drop(events);
        addr.connect().await.unwrap();

        // More messages than the stream would hold.
        for i in 0..100 {
            script
                .unbounded_send(Ok(Message::Text(i.to_string().into())))
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        addr.send_text("still here").await.unwrap();
        assert!(sent_contains(
            &sent,
            |m| matches!(m, Message::Text(t) if t.as_str() == "still here")
        ));
    }

    // ------------------------------------------------------------------
    // Stopped client, client run by the application
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn stopped_client_answers_every_request() {
        let (transport, _) = MockTransport::scripted(vec![]);
        let addr = client(transport, TestHandler::default());
        addr.stop().await;

        assert_eq!(addr.connect().await, Err(Error::Stopped));
        assert_eq!(addr.send_text("nope").await, Err(Error::Stopped));
        assert!(!addr.is_connected().await);
        assert_eq!(addr.close(1000, "").await, Ok(()));
        addr.disconnect().await;
        addr.reconnect();
        addr.stop().await;
    }

    #[tokio::test]
    async fn built_client_runs_once_its_driver_does() {
        let (sink, _sent) = mock_sink(usize::MAX);
        let (_script, stream) = scripted_stream();
        let (transport, _) = MockTransport::scripted(vec![Ok((sink, stream))]);
        let handler = TestHandler::default();
        let (addr, driver) = WsClient::builder("test", "ws://localhost", config())
            .unwrap()
            .transport(transport)
            .build(handler.clone());

        // Requested before the client runs.
        let connect = addr.connect();
        let driver = tokio::spawn(driver);
        connect.await.unwrap();
        assert!(handler.log_contains("connected"));

        // The driver completes when the client stopped.
        drop(addr);
        tokio::time::timeout(Duration::from_secs(1), driver)
            .await
            .expect("the driver must end with its last handle")
            .unwrap();
    }
}
