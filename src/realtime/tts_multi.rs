//! Several text-to-speech streams multiplexed over one websocket.
//!
//! One background task reads the socket and routes each event to its stream
//! by `stream_id`, so streams can be consumed in any order and from different
//! tasks. Events wait in an unbounded per-stream queue: a stream nobody reads
//! holds its audio in memory rather than stalling the others.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use futures_util::{SinkExt, Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

use super::tts::{TtsChunk, TtsConfig, parse_frame, send_cancel, send_keepalive, send_text};
use super::{Connection, WsSink, WsStream, send_json};
use crate::error::{Error, Result};

/// The server accepts at most this many concurrent streams per connection.
pub const MAX_STREAMS_PER_CONNECTION: usize = 5;

type SharedSink = Arc<tokio::sync::Mutex<WsSink>>;
type ChunkSender = mpsc::UnboundedSender<Result<TtsChunk>>;

/// One stream id in use on the connection.
enum Slot {
    /// Its events go to a handle.
    Open(ChunkSender),
    /// Nobody listens any more, but the server has not said `terminated`.
    /// The id stays taken until then, or a late event of the old stream would
    /// reach a new one with the same id and end it.
    Draining,
}

type Slots = HashMap<String, Slot>;

/// The stream ids in use. `None` once the connection has ended, after which
/// no stream can be opened.
struct Registry(Mutex<Option<Slots>>);

impl Registry {
    fn lock(&self) -> MutexGuard<'_, Option<Slots>> {
        // The map is consistent after every statement that touches it, so a
        // panic elsewhere while it was held leaves nothing to repair.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hand one event to its stream. The id is free again once the stream is
    /// terminated; a stream that failed or lost its handle drains until then.
    fn deliver(&self, stream_id: &str, chunk: Result<TtsChunk>) {
        let mut slots = self.lock();
        let Some(map) = slots.as_mut() else { return };
        let Some(slot) = map.get_mut(stream_id) else { return };
        let terminated = matches!(&chunk, Ok(chunk) if chunk.terminated);
        let failed = chunk.is_err();
        if let Slot::Open(sender) = slot
            && (sender.send(chunk).is_err() || failed)
        {
            *slot = Slot::Draining;
        }
        if terminated {
            map.remove(stream_id);
        }
    }

    /// End every stream, with `cause` when the connection failed rather than
    /// closed.
    fn close(&self, cause: Option<Error>) {
        let Some(map) = self.lock().take() else { return };
        if let Some(cause) = cause {
            let cause = Arc::new(cause);
            for slot in map.values() {
                if let Slot::Open(sender) = slot {
                    let _ = sender.send(Err(Error::Shared(Arc::clone(&cause))));
                }
            }
        }
    }
}

/// Read the socket until it closes, routing each event to its stream. Streams
/// still open then were cut short, so each gets the cause.
async fn route(mut socket: WsStream, registry: Arc<Registry>) {
    // An error that names no stream concerns the connection when the server
    // closes it next. When it does not, the streams on it are fine.
    let mut reported = None;
    let cause = loop {
        match socket.next().await {
            None | Some(Ok(Message::Close(_))) => break Error::Closed,
            Some(Err(e)) => break Error::from(e),
            Some(Ok(Message::Text(text))) => match parse_frame(text.as_str()) {
                (Some(stream_id), chunk) => registry.deliver(&stream_id, chunk),
                (None, Err(e @ Error::Api(_))) => reported = Some(e),
                (None, _) => {}
            },
            Some(Ok(_)) => {}
        }
    };
    registry.close(Some(reported.unwrap_or(cause)));
}

/// An id between its registration and the end of the send that opens it.
/// Dropped early, by a failed send or a cancelled `open_stream`, it gives the
/// id back.
struct Opening<'a> {
    registry: &'a Registry,
    stream_id: &'a str,
    /// The config may be on its way, so the server may open the stream.
    sending: bool,
    done: bool,
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if let Some(map) = self.registry.lock().as_mut() {
            if self.sending {
                map.insert(self.stream_id.to_owned(), Slot::Draining);
            } else {
                map.remove(self.stream_id);
            }
        }
    }
}

/// A websocket that carries up to [`MAX_STREAMS_PER_CONNECTION`] synthesis
/// streams. Dropping it stops the reader, which ends every stream on it.
pub struct TtsConnection {
    sink: SharedSink,
    registry: Arc<Registry>,
    reader: JoinHandle<()>,
}

impl TtsConnection {
    pub(crate) fn new(conn: Connection) -> Self {
        let (sink, socket) = conn.into_split();
        let registry = Arc::new(Registry(Mutex::new(Some(HashMap::new()))));
        let reader = tokio::spawn(route(socket, Arc::clone(&registry)));
        Self { sink: Arc::new(tokio::sync::Mutex::new(sink)), registry, reader }
    }

    /// Start a stream. Its `stream_id` must not be in use on this connection.
    /// An id stays in use until the server terminates its stream, which for a
    /// cancelled or failed one is a moment after the handle is done with it.
    pub async fn open_stream(&self, config: &TtsConfig) -> Result<TtsStream> {
        if config.stream_id.is_empty() {
            return Err(Error::InvalidInput("a stream needs a non-empty stream_id".into()));
        }
        let (sender, events) = mpsc::unbounded_channel();
        {
            let mut slots = self.registry.lock();
            let map = slots.as_mut().ok_or(Error::Closed)?;
            if map.contains_key(&config.stream_id) {
                return Err(Error::InvalidInput(format!(
                    "stream {:?} is still in use on this connection",
                    config.stream_id
                )));
            }
            // Draining ids are not counted: whether the server still does is
            // its call, and it says so.
            let open = map.values().filter(|slot| matches!(slot, Slot::Open(_))).count();
            if open >= MAX_STREAMS_PER_CONNECTION {
                return Err(Error::InvalidInput(format!(
                    "a connection carries at most {MAX_STREAMS_PER_CONNECTION} streams"
                )));
            }
            // Registered before the config goes out, so the first event
            // cannot arrive ahead of its queue.
            map.insert(config.stream_id.clone(), Slot::Open(sender));
        }
        let mut opening = Opening {
            registry: &self.registry,
            stream_id: &config.stream_id,
            sending: false,
            done: false,
        };
        let mut sink = self.sink.lock().await;
        opening.sending = true;
        send_json(&mut sink, config).await?;
        opening.done = true;
        drop(sink);
        Ok(TtsStream { stream_id: config.stream_id.clone(), sink: Arc::clone(&self.sink), events })
    }

    /// Keep the connection open while no stream runs on it. Send one every 20
    /// to 30 seconds; it does not extend a stream that waits for text.
    pub async fn keepalive(&self) -> Result<()> {
        send_keepalive(&mut *self.sink.lock().await).await
    }

    /// Close the socket. Streams still open end without a `terminated` event.
    pub async fn close(&self) -> Result<()> {
        self.registry.close(None);
        self.sink.lock().await.close().await?;
        Ok(())
    }
}

impl Drop for TtsConnection {
    fn drop(&mut self) {
        self.reader.abort();
        self.registry.close(None);
    }
}

/// One stream on a [`TtsConnection`]. Dropping it stops delivery to this
/// handle but does not stop the server generating; call
/// [`cancel`](Self::cancel) for that.
pub struct TtsStream {
    stream_id: String,
    sink: SharedSink,
    events: mpsc::UnboundedReceiver<Result<TtsChunk>>,
}

impl TtsStream {
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// Send one chunk of text. Set `text_end` on the final chunk.
    pub async fn send_text(&self, text: &str, text_end: bool) -> Result<()> {
        send_text(&mut *self.sink.lock().await, &self.stream_id, text, text_end).await
    }

    /// End the utterance without sending more text.
    pub async fn finish(&self) -> Result<()> {
        self.send_text("", true).await
    }

    /// Abandon the stream server-side so no further audio is generated.
    pub async fn cancel(&self) -> Result<()> {
        send_cancel(&mut *self.sink.lock().await, &self.stream_id).await
    }

    /// The next audio chunk, or `None` once the stream has ended: after its
    /// `terminated` chunk, after an error, or when this side closed the
    /// connection. A connection the server closed is an error first.
    pub async fn next_audio(&mut self) -> Option<Result<TtsChunk>> {
        self.events.recv().await
    }
}

impl Stream for TtsStream {
    type Item = Result<TtsChunk>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.poll_recv(cx)
    }
}
