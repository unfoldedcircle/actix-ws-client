//! Event stream of a client without a handler of its own, see
//! [`crate::WsClientBuilder::spawn_events`].

use crate::Error;
use crate::handler::{DisconnectReason, HandlerAction, WebSocketMessageHandler};
use bytes::Bytes;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

/// Number of events that may wait in a [`WsEvents`] stream before the client stops
/// reading from its connection.
const EVENT_QUEUE: usize = 32;

/// What happened on a WebSocket client: the callbacks of
/// [`WebSocketMessageHandler`] as values.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum WsEvent {
    /// The connection is established, see [`WebSocketMessageHandler::on_connected`].
    Connected,
    /// A text message was received.
    Text(String),
    /// A binary message was received.
    Binary(Bytes),
    /// The connection ended for the given reason, see
    /// [`WebSocketMessageHandler::on_closed`]. Followed by
    /// [`WsEvent::Disconnected`].
    Closed(DisconnectReason),
    /// The connection is gone, see [`WebSocketMessageHandler::on_disconnected`].
    Disconnected,
    /// A connection attempt or the connection failed, see
    /// [`WebSocketMessageHandler::on_error`].
    Error(Error),
    /// The client gave up reconnecting, see
    /// [`WebSocketMessageHandler::on_reconnect_exhausted`].
    ReconnectExhausted,
}

/// The events of a WebSocket client, in the order they happened.
///
/// The stream ends when the client stopped. It holds at most a few received
/// messages: a client whose events are not taken stops reading from its connection,
/// which slows down the server instead of growing a queue. Connection state events
/// are never dropped and never held back.
///
/// Dropping the stream does not stop the client; its events are discarded then.
#[derive(Debug)]
pub struct WsEvents(mpsc::Receiver<WsEvent>);

impl WsEvents {
    /// Waits for the next event. Returns `None` once the client stopped.
    ///
    /// Cancel safe: no event is lost if the future is dropped.
    pub async fn recv(&mut self) -> Option<WsEvent> {
        self.0.recv().await
    }
}

impl futures::Stream for WsEvents {
    type Item = WsEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<WsEvent>> {
        self.0.poll_recv(cx)
    }
}

/// Events on their way into the stream, in the order of the callbacks.
type Queue = Arc<Mutex<VecDeque<WsEvent>>>;

/// Creates the parts of an event stream: the handler recording the callbacks, the
/// driver's side delivering them, and the stream itself.
pub(crate) fn event_stream() -> (EventHandler, Outbox, WsEvents) {
    let (tx, rx) = mpsc::channel(EVENT_QUEUE);
    let queue = Queue::default();
    (
        EventHandler(queue.clone()),
        Outbox { queue, tx },
        WsEvents(rx),
    )
}

/// Handler turning every callback into a [`WsEvent`].
///
/// A callback cannot wait for the stream, so the events are queued and delivered by
/// the driver, see [`Outbox`].
pub(crate) struct EventHandler(Queue);

impl EventHandler {
    fn push(&mut self, event: WsEvent) -> Vec<HandlerAction> {
        self.0.lock().unwrap().push_back(event);
        Vec::new()
    }
}

impl WebSocketMessageHandler for EventHandler {
    fn on_text(&mut self, text: String) -> Vec<HandlerAction> {
        self.push(WsEvent::Text(text))
    }

    fn on_binary(&mut self, data: Bytes) -> Vec<HandlerAction> {
        self.push(WsEvent::Binary(data))
    }

    fn on_connected(&mut self) -> Vec<HandlerAction> {
        self.push(WsEvent::Connected)
    }

    fn on_closed(&mut self, reason: &DisconnectReason) -> Vec<HandlerAction> {
        self.push(WsEvent::Closed(reason.clone()))
    }

    fn on_disconnected(&mut self) {
        self.push(WsEvent::Disconnected);
    }

    fn on_error(&mut self, error: &Error) -> Vec<HandlerAction> {
        self.push(WsEvent::Error(error.clone()))
    }

    fn on_reconnect_exhausted(&mut self) -> Vec<HandlerAction> {
        self.push(WsEvent::ReconnectExhausted)
    }
}

/// The driver's side of an event stream.
pub(crate) struct Outbox {
    queue: Queue,
    tx: mpsc::Sender<WsEvent>,
}

impl Outbox {
    /// Moves the queued events into the stream, as far as it takes them. Returns
    /// whether events are left: the driver then reads no further frame.
    pub(crate) fn flush(&self) -> bool {
        let mut queue = self.queue.lock().unwrap();
        while let Some(event) = queue.pop_front() {
            match self.tx.try_send(event) {
                Ok(()) => {}
                Err(TrySendError::Full(event)) => {
                    queue.push_front(event);
                    return true;
                }
                // Nobody reads the stream anymore.
                Err(TrySendError::Closed(_)) => queue.clear(),
            }
        }
        false
    }

    /// Waits until the stream takes an event again, or is dropped.
    pub(crate) async fn ready(&self) {
        // The permit is released at once: only the driver sends on this channel.
        let _ = self.tx.reserve().await;
    }

    /// Delivers all queued events, waiting for the consumer of the stream.
    pub(crate) async fn drain(&self) {
        while self.flush() {
            self.ready().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn events_are_delivered_in_order_and_held_back_while_the_stream_is_full() {
        let (mut handler, outbox, mut events) = event_stream();
        for i in 0..EVENT_QUEUE + 2 {
            handler.on_text(i.to_string());
        }

        assert!(outbox.flush(), "two events do not fit");
        for i in 0..EVENT_QUEUE + 2 {
            assert_eq!(events.recv().await, Some(WsEvent::Text(i.to_string())));
            outbox.ready().await;
            outbox.flush();
        }
        assert!(!outbox.flush());
    }

    #[tokio::test]
    async fn events_of_a_dropped_stream_are_discarded() {
        let (mut handler, outbox, events) = event_stream();
        drop(events);
        handler.on_connected();

        assert!(!outbox.flush());
        outbox.drain().await;
        assert!(handler.0.lock().unwrap().is_empty());
    }
}
