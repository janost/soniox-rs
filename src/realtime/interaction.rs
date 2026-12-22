//! A live Omnio interaction over a websocket.
//!
//! One connection carries the whole conversation: the user's audio goes up as
//! binary frames, Omnio's speech and everything else comes down as JSON. The
//! server ends the interaction when the connection closes, so there is no
//! reconnect; [`Client::resume_interaction`](crate::Client::resume_interaction)
//! starts a new interaction that continues an ended one.

use std::borrow::Cow;
use std::collections::HashSet;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use base64::Engine;
use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Deserializer, Serialize};
use tokio_tungstenite::tungstenite::Message;
use url::Url;

use super::tts::TtsTimestamps;
use super::{Connection, WsSink, WsStream, poll_text, send_json, send_static};
use crate::client::Timeouts;
use crate::error::{ApiError, Error, Result};
use crate::interaction::{
    EndReason, EventSource, InteractionAudioFormat, InteractionConfig, ResumeConfig, ToolStatus,
};
use crate::types::{AudioFormat, InteractionId, ToolCallId, is_false};

/// Largest audio frame the server takes. A larger one ends the interaction,
/// so [`InteractionSink::send_audio`] refuses it.
pub const MAX_AUDIO_FRAME_BYTES: usize = 65_536;

/// The first message of every interaction: its id and the audio formats in
/// effect. Set up capture and playback from these rather than from the
/// config, which a client that joined an interaction never saw.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct InteractionReady {
    pub interaction_id: InteractionId,
    pub input_format: AudioFormat,
    /// `None` when `input_format` is `Auto`: the container says.
    pub input_sample_rate: Option<u32>,
    pub input_num_channels: Option<u16>,
    pub output_format: InteractionAudioFormat,
    pub output_sample_rate: u32,
}

/// Who or what stopped an output.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CancelCause {
    /// The user spoke or typed over it.
    User,
    /// Omnio stopped itself, e.g. to react to an event.
    Agent,
    /// [`InteractionSink::stop_agent_output`].
    App,
    Error,
    /// The interaction ended.
    Shutdown,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Why the server dropped one message.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RejectReason {
    TooLong,
    /// Send it again later.
    RateLimited,
    /// The interaction was created without `typing_enabled`.
    TypingDisabled,
    /// The interaction was created without the switch for this event source.
    EventsDisabled,
    /// An interaction holds at most 32 state names.
    TooManyNames,
    InvalidJson,
    InvalidMessage,
    UnknownType,
    #[default]
    #[serde(other)]
    Unknown,
}

/// One message from the server.
///
/// What Omnio says arrives as numbered outputs. An output is an
/// `AgentOutputStart`, then text and audio chunks, then `AgentOutputTextEnd`
/// and `AgentOutputEnd`. Play outputs in order and without a gap: the next
/// one can start arriving while the last is still playing.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum InteractionMessage {
    /// The interaction is running. [`InteractionSession`] has already taken
    /// this one, see [`InteractionSession::ready`].
    InteractionReady(InteractionReady),
    /// The interaction is over. The stream ends next.
    InteractionEnded {
        reason: EndReason,
        message: Option<String>,
    },
    /// The server could not use a message. A rejected tool result leaves its
    /// call open.
    MessageRejected {
        reason: RejectReason,
        message: String,
        /// The `type` of the rejected message, when it was a known one.
        message_type: Option<String>,
    },

    /// A caption of the speech so far. Replaces the last one; empty clears it.
    UserHearing {
        /// The settled start of it.
        #[serde(rename = "final")]
        settled: String,
        /// The rest, which can still change.
        #[serde(rename = "nonfinal")]
        provisional: String,
    },
    /// The user's words, now part of the conversation. One stretch of speech
    /// can arrive in several pieces.
    UserInput {
        text: String,
        /// Typed rather than spoken.
        typed: bool,
    },
    /// An event entered the conversation.
    EventRecorded {
        content: String,
        source: EventSource,
    },
    UserTextRejected {
        reason: RejectReason,
        message: String,
    },
    EventRejected {
        reason: RejectReason,
        message: String,
    },
    /// The named state keeps its earlier content.
    StateRejected {
        reason: RejectReason,
        name: String,
        message: String,
    },

    /// Indexes rise and can skip.
    AgentOutputStart {
        output_index: u32,
    },
    /// Text runs ahead of the audio that speaks it.
    AgentOutputText {
        output_index: u32,
        text: String,
    },
    AgentOutputAudio {
        output_index: u32,
        /// Decoded, in the output format. Can be empty when only timestamps
        /// came.
        #[serde(deserialize_with = "from_base64")]
        audio: Vec<u8>,
        /// Present when the config asked for timestamps.
        timestamps: Option<TtsTimestamps>,
    },
    /// The whole text of the output, in place of the chunks so far.
    AgentOutputTextEnd {
        output_index: u32,
        text: String,
    },
    /// All audio of the output has been sent. Playback must still drain.
    AgentOutputEnd {
        output_index: u32,
    },
    /// Stop playing the output, drop what is left of it and report the final
    /// position. Can come after `AgentOutputEnd`.
    AgentOutputCancel {
        output_index: u32,
        cause: CancelCause,
    },
    /// What the user heard of a cancelled output, in place of its text. Empty
    /// when they heard none of it. The last message about the output.
    AgentOutputHeard {
        output_index: u32,
        text: String,
    },

    /// Omnio called a tool of any kind. For display only.
    ToolStart(ToolCall),
    /// A function tool to run here. Answer it with
    /// [`InteractionSink::send_tool_result`].
    ToolCall(ToolCall),
    /// Still waiting for a result. Repeats.
    ToolPending {
        call_id: ToolCallId,
    },
    /// The call timed out or the interaction ended. A late result is ignored.
    ToolCancel {
        call_id: ToolCallId,
    },
    /// The outcome of a call as Omnio read it, whoever ran it. The last
    /// message about the call.
    ToolResult {
        call_id: ToolCallId,
        status: ToolStatus,
        output: String,
    },

    /// A message this crate does not know. The server adds types without
    /// notice, so skip it.
    #[serde(other)]
    Unknown,
}

/// One call Omnio made to a tool.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct ToolCall {
    pub call_id: ToolCallId,
    pub name: String,
    /// The arguments Omnio chose, as JSON text. Validate them before use.
    pub arguments: String,
}

fn from_base64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    let encoded = Cow::<str>::deserialize(deserializer)?;
    base64::engine::general_purpose::STANDARD
        .decode(encoded.as_bytes())
        .map_err(serde::de::Error::custom)
}

/// Decode one server frame. The server's `error` message becomes
/// `Error::Api`, so callers never match on it.
fn parse(raw: &str) -> Result<InteractionMessage> {
    #[derive(Deserialize)]
    struct Head<'a> {
        #[serde(borrow, rename = "type")]
        kind: Cow<'a, str>,
    }
    if serde_json::from_str::<Head<'_>>(raw)?.kind == "error" {
        return Err(ApiError::from_interaction_frame(raw)?.into());
    }
    Ok(serde_json::from_str(raw)?)
}

/// The message that opens a connection made with a project key.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Start<'a> {
    Create(&'a InteractionConfig),
    Resume {
        interaction_id: &'a InteractionId,
        #[serde(flatten)]
        config: &'a ResumeConfig,
    },
}

/// One running interaction. Split it to stream audio and read messages as
/// independent tasks.
///
/// Read messages without pause: the server ends an interaction whose client
/// leaves 150 of them waiting. End it with [`InteractionSink::stop`]; dropping
/// both halves closes the connection, which ends it as
/// [`EndReason::ClientDisconnect`].
pub struct InteractionSession {
    ready: InteractionReady,
    sink: InteractionSink,
    stream: InteractionStream,
}

impl InteractionSession {
    /// Join an interaction a backend created over REST, with the URL and the
    /// single-use key from its [`InteractionGrant`](crate::rest::InteractionGrant).
    /// Needs no [`Client`](crate::Client), because the caller has no project key.
    pub async fn join(
        ws_url: &str,
        temp_api_key: &SecretString,
        timeouts: Timeouts,
    ) -> Result<Self> {
        let url = Url::parse(ws_url)
            .map_err(|e| Error::InvalidInput(format!("ws_url is not a URL: {e}")))?;
        let conn =
            Connection::connect(&url, temp_api_key.expose_secret(), timeouts.connect).await?;
        Self::open(conn, None, timeouts.request).await
    }

    /// Send the opening message, if any, and wait for the server to report
    /// the interaction ready. The wait gets the budget of a REST round trip
    /// rather than of a connect, because the server lists the tools of every
    /// MCP server first.
    pub(crate) async fn open(
        mut conn: Connection,
        start: Option<Start<'_>>,
        budget: Duration,
    ) -> Result<Self> {
        if let Some(start) = start {
            conn.send_json(&start).await?;
        }
        let (sink, stream) = conn.into_split();
        let mut stream = InteractionStream { inbound: stream, over: false, closed: false };
        let ready = tokio::time::timeout(budget, stream.ready())
            .await
            .map_err(|_| Error::Timeout("the interaction to start".into()))??;
        Ok(Self { ready, sink: InteractionSink { out: sink, reported: HashSet::new() }, stream })
    }

    /// The id and audio formats of the interaction.
    pub fn ready(&self) -> &InteractionReady {
        &self.ready
    }

    pub fn split(self) -> (InteractionSink, InteractionStream) {
        (self.sink, self.stream)
    }
}

/// The outbound half: the user's audio, and everything the application tells
/// Omnio.
pub struct InteractionSink {
    out: WsSink,
    /// Outputs whose final position went out.
    reported: HashSet<u32>,
}

impl InteractionSink {
    /// Send the user's audio in the input format, 20 to 100 ms at a time.
    ///
    /// Send for the whole interaction, silence and Omnio's own turns
    /// included: Omnio listens while it speaks, and tells a pause from a
    /// finished thought by the silence.
    pub async fn send_audio(&mut self, audio: impl Into<Bytes>) -> Result<()> {
        let audio = audio.into();
        if audio.len() > MAX_AUDIO_FRAME_BYTES {
            return Err(Error::InvalidInput(format!(
                "an audio frame of {} bytes exceeds the {MAX_AUDIO_FRAME_BYTES} byte limit",
                audio.len()
            )));
        }
        self.out.send(Message::Binary(audio)).await?;
        Ok(())
    }

    /// Send text the user typed. Omnio takes it as a finished turn, and as an
    /// interruption when it is speaking.
    pub async fn send_user_text(&mut self, text: &str) -> Result<()> {
        send_json(&mut self.out, &Outbound::UserText { text }).await
    }

    /// Report that something happened. Omnio decides whether to mention it.
    ///
    /// `urgent` makes Omnio consider the event at once, even if that means
    /// talking over the user.
    pub async fn send_event(
        &mut self,
        source: EventSource,
        content: &str,
        urgent: bool,
    ) -> Result<()> {
        let event = Outbound::Event { source, content, allow_interrupting_user: urgent };
        send_json(&mut self.out, &event).await
    }

    /// Tell Omnio what a named part of the application shows now, replacing
    /// what it held; `None` clears it. Never makes Omnio speak. When an event
    /// goes with the change, send the state first.
    pub async fn send_state(&mut self, name: &str, content: Option<&str>) -> Result<()> {
        send_json(&mut self.out, &Outbound::State { name, content }).await
    }

    /// Answer a [`InteractionMessage::ToolCall`]: `Ok` with what the tool
    /// returned, `Err` with why it failed. Omnio reads either as it is.
    pub async fn send_tool_result(
        &mut self,
        call_id: &ToolCallId,
        outcome: std::result::Result<&str, &str>,
    ) -> Result<()> {
        let answer = Outbound::ToolResult { call_id, result: outcome.ok(), error: outcome.err() };
        send_json(&mut self.out, &answer).await
    }

    /// Report how much of an output the user has heard, from the player's
    /// clock rather than from what has arrived.
    ///
    /// Report about every 250 ms while an output plays, and once with `done`
    /// when it has played out or was stopped. Without reports Omnio assumes
    /// nothing was heard and repeats itself after an interruption. The
    /// protocol allows one final report per output, so later ones are
    /// dropped here.
    pub async fn report_position(
        &mut self,
        output_index: u32,
        played: Duration,
        done: bool,
    ) -> Result<()> {
        if self.reported.contains(&output_index) {
            return Ok(());
        }
        let position = Outbound::Position { output_index, played_s: played.as_secs_f64(), done };
        send_json(&mut self.out, &position).await?;
        if done {
            self.reported.insert(output_index);
        }
        Ok(())
    }

    /// Stop what Omnio is saying and has queued, without ending the
    /// interaction. Omnio does not react to it.
    pub async fn stop_agent_output(&mut self) -> Result<()> {
        send_static(&mut self.out, r#"{"type":"stop_agent_output"}"#).await
    }

    /// End the interaction. The server sends what is left and then
    /// [`InteractionMessage::InteractionEnded`], so keep reading until the
    /// stream ends.
    pub async fn stop(&mut self) -> Result<()> {
        send_static(&mut self.out, r#"{"type":"stop"}"#).await
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Outbound<'a> {
    UserText {
        text: &'a str,
    },
    Event {
        source: EventSource,
        content: &'a str,
        #[serde(skip_serializing_if = "is_false")]
        allow_interrupting_user: bool,
    },
    State {
        name: &'a str,
        /// `null` clears the name, so it is always sent.
        content: Option<&'a str>,
    },
    ToolResult {
        call_id: &'a ToolCallId,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<&'a str>,
    },
    Position {
        output_index: u32,
        played_s: f64,
        done: bool,
    },
}

/// The inbound half. Ends after [`InteractionMessage::InteractionEnded`].
///
/// The server's `error` message surfaces as `Err(Error::Api(..))` and is
/// fatal. A connection that closes before the interaction ended surfaces as
/// `Err(Error::Closed)`, because a silent end would read as a finished
/// conversation. A message that does not decode surfaces as an error too, and
/// the stream goes on after it.
pub struct InteractionStream {
    inbound: WsStream,
    /// The server said the interaction is over.
    over: bool,
    /// The connection is gone.
    closed: bool,
}

impl InteractionStream {
    /// The next message, or `None` once the interaction has ended.
    pub async fn next(&mut self) -> Option<Result<InteractionMessage>> {
        StreamExt::next(self).await
    }

    async fn ready(&mut self) -> Result<InteractionReady> {
        loop {
            match self.next().await.unwrap_or(Err(Error::Closed))? {
                InteractionMessage::InteractionReady(ready) => return Ok(ready),
                InteractionMessage::InteractionEnded { reason, message } => {
                    let message =
                        message.unwrap_or_else(|| format!("ended before it started: {reason:?}"));
                    return Err(ApiError::new(0, message).into());
                }
                _ => {}
            }
        }
    }
}

impl Stream for InteractionStream {
    type Item = Result<InteractionMessage>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.closed {
            return Poll::Ready(None);
        }
        let failure = match ready!(poll_text(&mut self.inbound, cx)) {
            Some(Ok(text)) => {
                let message = parse(&text);
                self.over |= matches!(
                    message,
                    Ok(InteractionMessage::InteractionEnded { .. }) | Err(Error::Api(_))
                );
                return Poll::Ready(Some(message));
            }
            Some(Err(error)) => error,
            None => Error::Closed,
        };
        self.closed = true;
        Poll::Ready((!self.over).then_some(Err(failure)))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_caption_and_an_input_decode() {
        assert_eq!(
            parse(r#"{"type":"user_hearing","final":"Can I move my","nonfinal":" cleaning"}"#)
                .unwrap(),
            InteractionMessage::UserHearing {
                settled: "Can I move my".into(),
                provisional: " cleaning".into()
            }
        );
        assert_eq!(
            parse(r#"{"type":"user_input","text":"Hi.","typed":true}"#).unwrap(),
            InteractionMessage::UserInput { text: "Hi.".into(), typed: true }
        );
    }

    #[test]
    fn audio_arrives_decoded_and_may_be_empty() {
        let audio = |raw: &str| match parse(raw).unwrap() {
            InteractionMessage::AgentOutputAudio { audio, timestamps, .. } => (audio, timestamps),
            other => panic!("expected audio, got {other:?}"),
        };
        let (bytes, timestamps) = audio(
            r#"{"type":"agent_output_audio","output_index":4,"audio":"AAECAw==","timestamps":null}"#,
        );
        assert_eq!((bytes, timestamps), (vec![0, 1, 2, 3], None));
        let (bytes, timestamps) = audio(
            r#"{"type":"agent_output_audio","output_index":4,"audio":"",
                "timestamps":{"characters":["T"],"character_start_times_seconds":[0.0],
                              "character_end_times_seconds":[0.06]}}"#,
        );
        assert!(bytes.is_empty());
        assert_eq!(timestamps.unwrap().characters, ["T"]);
    }

    #[test]
    fn a_new_message_type_and_a_new_reason_are_not_errors() {
        assert_eq!(
            parse(r#"{"type":"agent_mood","mood":"fine"}"#).unwrap(),
            InteractionMessage::Unknown
        );
        assert_eq!(
            parse(r#"{"type":"interaction_ended","reason":"moon_phase","message":null}"#).unwrap(),
            InteractionMessage::InteractionEnded { reason: EndReason::Unknown, message: None }
        );
    }

    /// A known type with a field missing has to be an error: folding it into
    /// `Unknown` would let an ended interaction look like a live one.
    #[test]
    fn a_known_message_that_does_not_decode_is_an_error() {
        assert!(matches!(parse(r#"{"type":"interaction_ended"}"#), Err(Error::Decode(_))));
        assert!(matches!(
            parse(
                r#"{"type":"agent_output_audio","output_index":1,"audio":"!!","timestamps":null}"#
            ),
            Err(Error::Decode(_))
        ));
    }

    #[test]
    fn an_error_message_becomes_an_api_error_with_its_field_problems() {
        let error = parse(
            r#"{"type":"error","error_code":400,"error_type":"invalid_request",
                "error_message":"Invalid request.","more_info":"https://docs.test/errors",
                "validation_errors":[{"error_type":"missing","location":"voice","message":"Field required"}]}"#,
        )
        .unwrap_err();
        let api = error.api().expect("an API error");
        assert_eq!((api.code, api.error_type.as_deref()), (400, Some("invalid_request")));
        assert_eq!(api.validation_errors[0].location, "voice");
        assert_eq!(api.more_info.as_deref(), Some("https://docs.test/errors"));
    }

    #[test]
    fn outbound_messages_match_the_documented_shapes() {
        let wire = |message: Outbound<'_>| serde_json::to_value(message).unwrap();
        let call = ToolCallId::from("c-1");
        assert_eq!(
            wire(Outbound::State { name: "draft", content: None }),
            json!({"type": "state", "name": "draft", "content": null})
        );
        assert_eq!(
            wire(Outbound::ToolResult { call_id: &call, result: Some("Done."), error: None }),
            json!({"type": "tool_result", "call_id": "c-1", "result": "Done."})
        );
        assert_eq!(
            wire(Outbound::ToolResult { call_id: &call, result: None, error: Some("No.") }),
            json!({"type": "tool_result", "call_id": "c-1", "error": "No."})
        );
        assert_eq!(
            wire(Outbound::Event {
                source: EventSource::System,
                content: "Paid.",
                allow_interrupting_user: false
            }),
            json!({"type": "event", "source": "system", "content": "Paid."})
        );
    }

    #[test]
    fn the_opening_messages_carry_their_config_flat() {
        let config = InteractionConfig::new("omnio-v1", "Emma", "You help.");
        assert_eq!(
            serde_json::to_value(Start::Create(&config)).unwrap(),
            json!({"type": "create", "model": "omnio-v1", "voice": "Emma", "instructions": "You help."})
        );
        let id = InteractionId::from("i-1");
        let config = ResumeConfig::new().with_typing(true);
        assert_eq!(
            serde_json::to_value(Start::Resume { interaction_id: &id, config: &config }).unwrap(),
            json!({"type": "resume", "interaction_id": "i-1", "typing_enabled": true})
        );
    }
}
