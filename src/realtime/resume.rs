//! Continuing a dropped realtime STT stream on a new connection.
//!
//! With `enable_reconnect` on, the server hands the session a token, numbers
//! its responses with `seq`, answers pings with pongs, and counts the
//! messages it received. A session whose connection drops presents the token
//! on a new connection and sends again what the server did not receive, so
//! the transcript carries on with nothing lost or repeated.
//!
//! A task owns the socket, so the two halves of a session never share one:
//! the [`AudioSink`](super::stt::AudioSink) hands it messages, the
//! [`EventStream`](super::stt::EventStream) reads what it passes on, and
//! between connections both keep working rather than failing.

use std::collections::{BTreeMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use secrecy::{ExposeSecret, SecretString};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, sleep, timeout};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use url::Url;

use super::stt::{Event, Frame};
use super::{Connection, Ws, WsSink, WsStream};
use crate::error::{ApiError, Error, Result};

/// The server's idle timeout when the config does not set one. It is also
/// how long a dropped stream waits to be continued, counted from the last
/// message the server received.
pub(crate) const DEFAULT_IDLE_TIMEOUT_MS: u32 = 20_000;

/// How often to ping, and how late a pong may be before the connection
/// counts as lost. A ceiling: a short idle timeout lowers it to a quarter of
/// that. Tighter than the documented quarter of the default (5 s), so a drop
/// is noticed in at most 4 s and most of the window is left to get back in.
const PING_INTERVAL: Duration = Duration::from_secs(2);

/// How long the answer to a `reconnect` message may take. A quarter of the
/// window at the default idle timeout.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// How long ending the session may spend, including taking a stranded stream
/// over just to end it. Short, because nobody is waiting for it.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// How many times a stream may be continued with nothing coming back in
/// between. Each success hands back a new token and a new window, so a
/// connection that answers and then dies before the resend reaches it would
/// otherwise be dialled again forever. A working stream answers something,
/// a result or a pong, between one drop and the next.
const MAX_SILENT_RESUMES: u32 = 5;

/// The commands the sink may queue before `send_audio` waits. The task
/// drains them while it dials too, so a full queue means a stalled socket.
pub(crate) const COMMAND_QUEUE: usize = 64;

/// What the dials need besides the stream's own state.
pub(crate) struct Resume {
    pub api_key: SecretString,
    pub connect_budget: Duration,
}

/// Why a stream ended in an error, for the sink to report. The events carry
/// the error itself, but a send that fails after the end would otherwise say
/// only `Closed` and hide the cause from a caller that writes before it reads.
#[derive(Clone, Default)]
pub(crate) struct Cause(Arc<OnceLock<Error>>);

impl Cause {
    /// The cause, or `Closed` for a stream that ended without one.
    pub(crate) fn error(&self) -> Error {
        self.0.get().map_or(Error::Closed, duplicate)
    }
}

/// The same error again, for a second reader. `Error` is not `Clone`; the
/// ones a stream ends with are, or share their source already.
fn duplicate(error: &Error) -> Error {
    match error {
        Error::Api(api) => Error::Api(api.clone()),
        Error::WebSocket(source) => Error::WebSocket(Arc::clone(source)),
        Error::StreamLost(why) => Error::StreamLost(why.clone()),
        Error::Refused { url, error } => Error::Refused { url: url.clone(), error: error.clone() },
        Error::Closed => Error::Closed,
        other => Error::StreamLost(other.to_string()),
    }
}

/// Start the task that owns `conn`. The config frame has gone out already.
pub(crate) fn spawn(
    conn: Connection,
    idle_timeout_ms: Option<u32>,
    resume: Resume,
) -> (mpsc::Sender<Message>, mpsc::UnboundedReceiver<Result<Event>>, Cause) {
    let (commands_tx, commands) = mpsc::channel(COMMAND_QUEUE);
    let (events, events_rx) = mpsc::unbounded_channel();
    let idle_timeout =
        Duration::from_millis(u64::from(idle_timeout_ms.unwrap_or(DEFAULT_IDLE_TIMEOUT_MS)));
    let driver = Driver {
        resume,
        idle_timeout,
        ping_interval: (idle_timeout / 4).min(PING_INTERVAL),
        log: Log::new(Instant::now()),
        over: None,
        audio_ended: false,
        commands,
        commands_open: true,
        events,
        cause: Cause::default(),
    };
    let cause = driver.cause.clone();
    tokio::spawn(driver.run(conn.ws));
    (commands_tx, events_rx, cause)
}

/// What a stream remembers to continue on a new connection: the token, the
/// responses already delivered, and the messages the server may not have.
///
/// Every message the server counts (audio, keepalive, finalize, agent text,
/// end of audio) goes through `record`; the config frame and pings do not. A
/// pong says the server had everything sent before its ping, which is when
/// messages leave the log, so pinging is what keeps it short.
#[derive(Debug)]
struct Log {
    token: Option<String>,
    url: Option<Url>,
    /// The `seq` of the last response passed on.
    last_seq: u64,
    /// When the server was last heard from. The window runs from the last
    /// message it received, which on a silent drop is before the drop was
    /// noticed, so this is where it is counted from. Any frame moves it, not
    /// just a pong: pongs queue behind unread audio, and results can keep
    /// coming long after the last one.
    heard_at: Instant,
    /// Whether anything has arrived on this stream. A ping sent with the
    /// config is answered only once the stream starts, so until then a
    /// missing pong says nothing about the connection.
    started: bool,
    /// Takeovers since the server last sent anything.
    silent_resumes: u32,
    count: u64,
    unconfirmed: VecDeque<(u64, Message)>,
    /// Ping id to the message count when it went out, and when.
    pings: BTreeMap<u64, (u64, Instant)>,
    next_ping: u64,
}

impl Log {
    fn new(now: Instant) -> Self {
        Self {
            token: None,
            url: None,
            last_seq: 0,
            heard_at: now,
            started: false,
            silent_resumes: 0,
            count: 0,
            unconfirmed: VecDeque::new(),
            pings: BTreeMap::new(),
            next_ping: 1,
        }
    }

    /// Keep a message that counts, before it goes out.
    fn record(&mut self, message: Message) {
        self.count += 1;
        self.unconfirmed.push_back((self.count, message));
    }

    /// The next ping, which the server answers with a pong carrying its id.
    fn ping(&mut self, now: Instant) -> String {
        let id = self.next_ping;
        self.next_ping += 1;
        self.pings.insert(id, (self.count, now));
        format!(r#"{{"type":"ping","id":{id}}}"#)
    }

    /// Drop the messages the server had when it answered this ping.
    fn pong(&mut self, id: Option<u64>, now: Instant) {
        let Some((confirmed, _)) = id.and_then(|id| self.pings.remove(&id)) else { return };
        self.heard_at = now;
        while self.unconfirmed.front().is_some_and(|(n, _)| *n <= confirmed) {
            self.unconfirmed.pop_front();
        }
    }

    /// Whether a ping has gone unanswered long enough to call the connection lost.
    fn pong_overdue(&self, now: Instant, limit: Duration) -> bool {
        self.started && self.pings.values().any(|(_, at)| now.duration_since(*at) > limit)
    }

    /// Forget the pings sent so far, so the wait for a pong starts now.
    fn clear_pings(&mut self, now: Instant) {
        self.pings.clear();
        self.heard_at = now;
    }

    /// Take the new connection's word for what it has, and say what to send
    /// again. The old connection's pings are gone with it.
    fn resend_after(&mut self, last_request: u64, token: String, now: Instant) -> Vec<Message> {
        self.token = Some(token);
        self.silent_resumes += 1;
        self.clear_pings(now);
        while self.unconfirmed.front().is_some_and(|(n, _)| *n <= last_request) {
            self.unconfirmed.pop_front();
        }
        self.unconfirmed.iter().map(|(_, message)| message.clone()).collect()
    }
}

/// How far a session is from over, once it is no longer simply live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// Both halves are gone, and the server has not been told yet.
    Closing,
    /// The stream is over.
    Ended,
    /// A newer connection has the stream. Closing this one with 1000 could
    /// end the stream under it, so it is dropped instead.
    Taken,
}

/// Why a connection stopped being live.
enum Live {
    /// The connection went away with the stream still out there. The error,
    /// when there was one, is what the caller hears if it cannot be continued.
    Lost(Option<Error>),
    /// The stream is over, or this session is.
    Over,
}

/// What one frame means for the connection it came on.
enum Flow {
    Continue,
    /// The stream ended. `close` says whether to send the 1000 close.
    End {
        close: bool,
    },
}

/// The server's answer to a `reconnect` message that took the stream over.
struct Reconnected {
    token: String,
    last_request: u64,
}

enum DialError {
    /// A newer connection holds the stream.
    Replaced(Error),
    /// The stream cannot be continued.
    Failed(Error),
}

/// Where a takeover goes and what it presents. Owned, so the dial does not
/// borrow the task while the task keeps draining the sink.
#[derive(Clone)]
struct Target {
    url: Url,
    token: String,
    last_seq: u64,
    api_key: SecretString,
    connect_budget: Duration,
}

#[derive(Serialize)]
struct ReconnectRequest<'a> {
    r#type: &'static str,
    reconnect_token: &'a str,
    last_seq: u64,
}

impl Target {
    fn request(&self) -> Result<Message> {
        let request = ReconnectRequest {
            r#type: "reconnect",
            reconnect_token: &self.token,
            last_seq: self.last_seq,
        };
        Ok(Message::Text(serde_json::to_string(&request)?.into()))
    }
}

struct Driver {
    resume: Resume,
    idle_timeout: Duration,
    ping_interval: Duration,
    log: Log,
    over: Option<Ending>,
    audio_ended: bool,
    commands: mpsc::Receiver<Message>,
    /// False once the sink is dropped.
    commands_open: bool,
    events: mpsc::UnboundedSender<Result<Event>>,
    cause: Cause,
}

impl Driver {
    async fn run(mut self, ws: Ws) {
        let mut link = Some(ws.split());
        while let Some((sink, stream)) = link.take() {
            match self.live(sink, stream).await {
                Live::Over => return,
                Live::Lost(error) => link = self.continue_stream(error).await,
            }
        }
        if self.over == Some(Ending::Closing) {
            self.end_stranded().await;
        }
    }

    /// Run one connection until it is lost or the stream is over.
    async fn live(&mut self, mut sink: WsSink, mut stream: WsStream) -> Live {
        let mut ticker = tokio::time::interval(self.ping_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            if self.both_halves_gone() {
                self.over = Some(Ending::Ended);
                close(sink, stream);
                return Live::Over;
            }
            tokio::select! {
                // In order: a pong that has arrived is read before the tick
                // that would call it overdue, however late this task runs, and
                // a flood of audio cannot hold the pings back.
                biased;
                frame = stream.next() => match frame {
                    Some(Ok(Message::Text(text))) => match self.received(&text) {
                        Flow::Continue => {}
                        Flow::End { close: true } => {
                            close(sink, stream);
                            return Live::Over;
                        }
                        Flow::End { close: false } => return Live::Over,
                    },
                    // A 1001 close is a server going away with the stream
                    // still there; only a terminal frame ends it.
                    Some(Ok(Message::Close(_))) | None => return Live::Lost(None),
                    Some(Err(e)) => return Live::Lost(Some(e.into())),
                    Some(Ok(_)) => {}
                },
                _ = ticker.tick() => {
                    let now = Instant::now();
                    if self.log.pong_overdue(now, self.ping_interval) {
                        return Live::Lost(Some(Error::StreamLost(
                            "a ping went unanswered".to_owned(),
                        )));
                    }
                    let ping = Message::Text(self.log.ping(now).into());
                    if let Err(e) = self.write(&mut sink, ping).await {
                        return self.after_failed_write(sink, stream, e).await;
                    }
                }
                command = self.commands.recv(), if self.commands_open => {
                    if let Some(message) = self.take(command) {
                        self.log.record(message.clone());
                        if let Err(e) = self.write(&mut sink, message).await {
                            return self.after_failed_write(sink, stream, e).await;
                        }
                    }
                }
                () = self.events.closed(), if !self.commands_open => {}
            }
        }
    }

    /// A write failed, so the connection is going. A server that ends the
    /// stream sends its reason and then closes, and a write can lose to the
    /// close while the reason sits unread. So what it sent is read first, for
    /// up to a ping interval, and the connection counts as lost only after.
    async fn after_failed_write(
        &mut self,
        sink: WsSink,
        mut stream: WsStream,
        error: Error,
    ) -> Live {
        let until = Instant::now() + self.ping_interval;
        loop {
            match tokio::time::timeout_at(until, stream.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => match self.received(&text) {
                    Flow::Continue => {}
                    Flow::End { close: true } => {
                        close(sink, stream);
                        return Live::Over;
                    }
                    Flow::End { close: false } => return Live::Over,
                },
                Ok(Some(Ok(Message::Close(_))) | Some(Err(_)) | None) | Err(_) => {
                    return Live::Lost(Some(error));
                }
                Ok(Some(Ok(_))) => {}
            }
        }
    }

    /// Continue the stream on a new connection, keeping what the sink sends
    /// meanwhile. `None` when there is nothing left to run: the events then
    /// carry the reason, unless the session itself was closed.
    async fn continue_stream(&mut self, error: Option<Error>) -> Option<(WsSink, WsStream)> {
        let resumable = self.over.is_none() && self.log.token.is_some();
        let Some(url) = self.log.url.clone().filter(|_| resumable) else {
            // Dropped before the server sent a token, or after the end.
            if self.over.is_none() {
                self.over = Some(Ending::Ended);
                if let Some(error) = error {
                    self.end_with(error);
                }
            }
            return None;
        };
        loop {
            if self.log.silent_resumes >= MAX_SILENT_RESUMES {
                // The server took it over each time and still holds it. End
                // it first, so that a fresh session does not run beside it.
                self.end_stranded().await;
                return self.fail(Error::StreamLost(format!(
                    "it was continued {MAX_SILENT_RESUMES} times with no response from the server"
                )));
            }
            let target = Target {
                url: url.clone(),
                token: self.log.token.clone().unwrap_or_default(),
                last_seq: self.log.last_seq,
                api_key: self.resume.api_key.clone(),
                connect_budget: self.resume.connect_budget,
            };
            let deadline = self.log.heard_at + self.idle_timeout;
            let dial = dial(target, deadline);
            tokio::pin!(dial);
            let outcome = loop {
                if self.both_halves_gone() {
                    self.over = Some(Ending::Closing);
                    return None;
                }
                tokio::select! {
                    outcome = &mut dial => break outcome,
                    command = self.commands.recv(), if self.commands_open => {
                        if let Some(message) = self.take(command) {
                            self.log.record(message);
                        }
                    }
                    () = self.events.closed(), if !self.commands_open => {}
                }
            };
            let (ws, reply) = match outcome {
                Ok(continued) => continued,
                Err(DialError::Replaced(error)) => {
                    self.over = Some(Ending::Taken);
                    self.end_with(error);
                    return None;
                }
                Err(DialError::Failed(error)) => return self.fail(error),
            };
            let resend = self.log.resend_after(reply.last_request, reply.token, Instant::now());
            let (mut sink, stream) = ws.split();
            let mut sent = true;
            for message in resend {
                if self.write(&mut sink, message).await.is_err() {
                    // The log is untouched, so the next takeover sends it all.
                    sent = false;
                    break;
                }
            }
            if sent {
                self.forward(Ok(Event { reconnected: true, ..Event::default() }));
                return Some((sink, stream));
            }
        }
    }

    /// End a stream that has no connection left to end it on. A stream
    /// nobody ends waits out its idle timeout, billed and holding a
    /// concurrency slot, so it is taken over once more, briefly, to be closed.
    /// The close goes out even when the answer is late: the server has the
    /// token by then. Best effort: the stream times out on its own if this
    /// does not get through.
    async fn end_stranded(&mut self) {
        self.over = Some(Ending::Ended);
        let (Some(url), Some(token)) = (self.log.url.clone(), self.log.token.clone()) else {
            return;
        };
        let target = Target {
            url,
            token,
            last_seq: self.log.last_seq,
            api_key: self.resume.api_key.clone(),
            connect_budget: CLOSE_TIMEOUT,
        };
        let key = target.api_key.expose_secret();
        let Ok(request) = target.request() else { return };
        let Ok(conn) = Connection::connect(&target.url, key, target.connect_budget).await else {
            return;
        };
        let (mut sink, mut stream) = conn.into_split();
        let _ = timeout(CLOSE_TIMEOUT, async {
            if sink.send(request).await.is_ok() {
                let _ = stream.next().await;
            }
        })
        .await;
        close(sink, stream);
    }

    /// Interpret one text frame and pass on what is the caller's.
    fn received(&mut self, text: &str) -> Flow {
        let frame: Frame = match serde_json::from_str(text) {
            Ok(frame) => frame,
            Err(e) => {
                self.forward(Err(e.into()));
                return Flow::Continue;
            }
        };
        self.log.started = true;
        self.log.silent_resumes = 0;
        let now = Instant::now();
        self.log.heard_at = now;
        match frame.kind.as_deref() {
            Some("reconnect") => {
                self.log.token = frame.reconnect_token;
                self.log.url = frame.reconnect_url.and_then(|url| Url::parse(&url).ok());
                // A ping sent before the stream started is answered once it
                // does, so the wait for a pong starts here.
                self.log.clear_pings(now);
                return Flow::Continue;
            }
            Some("pong") => {
                self.log.pong(frame.id, now);
                return Flow::Continue;
            }
            // Only ever the answer to a dial, which reads it itself.
            Some("reconnected") => return Flow::Continue,
            _ => {}
        }
        let seq = frame.seq;
        let finished = frame.finished;
        match frame.into_event() {
            Err(error) if is_replaced(&error) => {
                self.over = Some(Ending::Taken);
                self.end_with(error);
                Flow::End { close: false }
            }
            // Before the seq check: an error frame ends the stream whatever
            // it is numbered.
            Err(error) => {
                self.over = Some(Ending::Ended);
                self.end_with(error);
                Flow::End { close: true }
            }
            Ok(event) => {
                if let Some(seq) = seq {
                    // The end is the end whatever it is numbered.
                    if seq <= self.log.last_seq && !finished {
                        return Flow::Continue; // Sent again after a takeover.
                    }
                    self.log.last_seq = self.log.last_seq.max(seq);
                }
                self.forward(Ok(event));
                if finished {
                    self.over = Some(Ending::Ended);
                    Flow::End { close: true }
                } else {
                    Flow::Continue
                }
            }
        }
    }

    /// What a sink command means: the message to record and send, if any.
    /// The end of audio goes out once, and a dropped sink ends the audio.
    fn take(&mut self, command: Option<Message>) -> Option<Message> {
        let message = match command {
            Some(message) => message,
            None => {
                self.commands_open = false;
                Message::Text(Utf8Bytes::from_static(""))
            }
        };
        if is_end_of_audio(&message) {
            if self.audio_ended {
                // A second one is a second message the server counts.
                return None;
            }
            self.audio_ended = true;
        }
        Some(message)
    }

    /// A write that stalls past two pings has lost the connection, and
    /// nothing else in the task runs while it waits.
    async fn write(&self, sink: &mut WsSink, message: Message) -> Result<()> {
        match timeout(self.ping_interval * 2, sink.send(message)).await {
            Ok(result) => result.map_err(Error::from),
            Err(_) => Err(Error::StreamLost("a write stalled".to_owned())),
        }
    }

    fn both_halves_gone(&self) -> bool {
        !self.commands_open && self.events.is_closed()
    }

    fn fail<T>(&mut self, error: Error) -> Option<T> {
        self.over = Some(Ending::Ended);
        self.end_with(error);
        None
    }

    /// Pass on the error the stream ends with, and keep it for the sink.
    fn end_with(&self, error: Error) {
        let _ = self.cause.0.set(duplicate(&error));
        self.forward(Err(error));
    }

    /// Pass something on. Nobody may be reading, which is fine.
    fn forward(&self, item: Result<Event>) {
        let _ = self.events.send(item);
    }
}

/// The 1000 close, which is what tells the server the stream is over.
/// Without it the stream waits out its idle timeout.
///
/// Reads until the server hangs up, because a socket dropped with results
/// unread is reset, and a reset throws away what has not gone out yet, the
/// close behind a backlog of audio included. In a task of its own, so that the
/// end of the events does not wait for it.
fn close(mut sink: WsSink, mut stream: WsStream) {
    let frame = CloseFrame { code: CloseCode::Normal, reason: Utf8Bytes::from_static("") };
    tokio::spawn(timeout(CLOSE_TIMEOUT, async move {
        if sink.send(Message::Close(Some(frame))).await.is_ok() {
            while let Some(Ok(_)) = stream.next().await {}
        }
    }));
}

fn is_end_of_audio(message: &Message) -> bool {
    matches!(message, Message::Text(text) if text.is_empty())
}

fn is_replaced(error: &Error) -> bool {
    error.api().is_some_and(|e| e.error_type.as_deref() == Some("connection_replaced"))
}

/// Present the token until a connection takes the stream over or the window
/// closes. Each attempt gets half of what is left, so one that hangs cannot
/// use the window up, and attempts are spaced by a jittered wait so sessions
/// dropped together do not all come back together.
async fn dial(target: Target, deadline: Instant) -> Result<(Ws, Reconnected), DialError> {
    let mut delay = Duration::from_millis(250);
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(DialError::Failed(Error::StreamLost(
                "the window to continue it closed".to_owned(),
            )));
        }
        let ends = (now + ((deadline - now) / 2).max(Duration::from_secs(1))).min(deadline);
        match attempt(&target, ends).await {
            Attempt::Continued(ws, reply) => return Ok((*ws, reply)),
            Attempt::Replaced(error) => return Err(DialError::Replaced(error)),
            Attempt::Refused(error) => return Err(DialError::Failed(error)),
            Attempt::Retry => {}
        }
        let wait = delay / 2 + delay.mul_f64(jitter() / 2.0);
        sleep(wait.min(deadline.saturating_duration_since(Instant::now()))).await;
        delay = (delay * 2).min(PING_INTERVAL);
    }
}

enum Attempt {
    Continued(Box<Ws>, Reconnected),
    Replaced(Error),
    Refused(Error),
    /// The way in failed, not the stream: worth another try.
    Retry,
}

/// Present the token on one new connection.
async fn attempt(target: &Target, ends: Instant) -> Attempt {
    let left = || ends.saturating_duration_since(Instant::now()).max(Duration::from_millis(100));
    let budget = target.connect_budget.min(left());
    let mut ws =
        match Connection::connect(&target.url, target.api_key.expose_secret(), budget).await {
            Ok(conn) => conn.ws,
            // A 5xx is the way in being down, not a refusal.
            Err(error) if refused(&error) => return Attempt::Refused(error),
            Err(_) => return Attempt::Retry,
        };
    let request = match target.request() {
        Ok(request) => request,
        Err(error) => return Attempt::Refused(error),
    };
    if ws.send(request).await.is_err() {
        return Attempt::Retry;
    }
    let reply = timeout(left().min(REPLY_TIMEOUT), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => return Some(text),
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return None,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    let Ok(Some(text)) = reply else { return Attempt::Retry };
    // Something in the way answering with a page, not the server.
    let Ok(frame) = serde_json::from_str::<Frame>(&text) else { return Attempt::Retry };
    if frame.error_type.as_deref() == Some("connection_replaced") {
        let error = frame.into_event().err().unwrap_or_else(|| {
            ApiError::new(0, "a newer connection holds the stream")
                .with_error_type("connection_replaced")
                .into()
        });
        return Attempt::Replaced(error);
    }
    match (frame.kind.as_deref(), frame.reconnect_token.clone(), frame.last_request) {
        (Some("reconnected"), Some(token), Some(last_request)) => {
            Attempt::Continued(Box::new(ws), Reconnected { token, last_request })
        }
        // No count means no telling what the server has, and it transcribes
        // resent audio again rather than noticing.
        _ => Attempt::Refused(frame.into_event().err().unwrap_or_else(|| {
            Error::StreamLost("the server did not take the stream over".to_owned())
        })),
    }
}

/// Whether a failed connect was the server saying no, rather than the way in
/// being down or, with a 429, full for the moment.
fn refused(error: &Error) -> bool {
    matches!(error, Error::Refused { error, .. } if error.code < 500 && error.code != 429)
}

/// A number in `[0, 1)` that differs per call and per process.
fn jitter() -> f64 {
    let bits = RandomState::new().hash_one(std::time::SystemTime::now());
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn audio(byte: u8) -> Message {
        Message::Binary(vec![byte].into())
    }

    fn bytes(messages: &[Message]) -> Vec<u8> {
        messages.iter().map(|m| m.clone().into_data()[0]).collect()
    }

    #[test]
    fn a_pong_confirms_what_was_sent_before_its_ping() {
        let t0 = Instant::now();
        let mut log = Log::new(t0);
        log.record(audio(1));
        log.record(audio(2));
        let ping = log.ping(t0);
        assert_eq!(ping, r#"{"type":"ping","id":1}"#);
        log.record(audio(3));

        log.pong(Some(1), t0 + Duration::from_millis(50));
        assert_eq!(log.heard_at, t0 + Duration::from_millis(50));
        let rest: Vec<_> = log.unconfirmed.iter().map(|(_, m)| m.clone()).collect();
        assert_eq!(bytes(&rest), [3], "only what followed the ping is kept");

        log.pong(Some(7), t0 + Duration::from_secs(1));
        assert_eq!(log.heard_at, t0 + Duration::from_millis(50), "an unknown pong proves nothing");
    }

    #[test]
    fn the_new_connection_s_count_says_what_to_send_again() {
        let t0 = Instant::now();
        let mut log = Log::new(t0);
        for byte in 1..=4 {
            log.record(audio(byte));
        }
        log.ping(t0);
        let resend = log.resend_after(2, "token-2".to_owned(), t0);
        assert_eq!(bytes(&resend), [3, 4]);
        assert_eq!(log.token.as_deref(), Some("token-2"));
        assert_eq!(log.silent_resumes, 1);
        assert!(log.pings.is_empty(), "the old connection's pings are void");
    }

    #[test]
    fn an_unanswered_ping_counts_only_once_the_stream_has_started() {
        let t0 = Instant::now();
        let mut log = Log::new(t0);
        log.ping(t0);
        let later = t0 + Duration::from_secs(3);
        assert!(!log.pong_overdue(later, PING_INTERVAL), "a slow start is not a drop");
        log.started = true;
        assert!(log.pong_overdue(later, PING_INTERVAL));
        log.clear_pings(later);
        assert!(!log.pong_overdue(later + Duration::from_secs(1), PING_INTERVAL));
    }

    #[test]
    fn jitter_stays_in_the_unit_interval() {
        for _ in 0..100 {
            let j = jitter();
            assert!((0.0..1.0).contains(&j), "{j}");
        }
    }
}
