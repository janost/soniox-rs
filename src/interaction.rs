//! What an Omnio interaction is: its configuration, the tools it can call and
//! the items of its conversation. Shared by the websocket session
//! ([`crate::realtime::interaction`]) and the REST API
//! ([`crate::rest::Interactions`]).
//!
//! Omnio is Soniox's interaction model: one connection carries the user's
//! speech up and Omnio's speech down, with typed text, application state,
//! events and tool calls alongside.

use std::collections::BTreeMap;

use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize, Serializer};

use crate::error::{Error, Result};
use crate::types::{AudioFormat, Context, ToolCallId, is_false, wire_enum};

/// The Omnio model at the time of writing. [`crate::rest::Models::list_interaction`]
/// lists what a key can use.
pub const DEFAULT_INTERACTION_MODEL: &str = "omnio-v1";

/// Longest text of one [`send_user_text`] or [`send_event`], in UTF-8 bytes.
/// Over it the server drops the message and says so.
///
/// [`send_user_text`]: crate::InteractionSink::send_user_text
/// [`send_event`]: crate::InteractionSink::send_event
pub const MAX_USER_TEXT_BYTES: usize = 4000;

/// Longest content of one state value, in UTF-8 bytes.
pub const MAX_STATE_BYTES: usize = 4000;

/// Longest result or error of one tool call, in UTF-8 bytes. Over it the
/// server fails the call instead of passing the text to Omnio.
pub const MAX_TOOL_RESULT_BYTES: usize = 65_536;

/// Characters that the instructions and the tool definitions share.
pub const MAX_INSTRUCTIONS_AND_TOOLS_CHARS: usize = 32_000;

/// Tool definitions one interaction can carry.
pub const MAX_TOOLS: usize = 64;

wire_enum! {
    /// Audio encodings Omnio can speak in.
    pub enum InteractionAudioFormat {
        PcmS16Le => "pcm_s16le",
        PcmF32Le => "pcm_f32le",
        Mulaw => "mulaw",
        Alaw => "alaw",
        Wav => "wav",
        Aac => "aac",
        Mp3 => "mp3",
        Opus => "opus",
        Flac => "flac",
    }
}

wire_enum! {
    /// Where an event came from.
    pub enum EventSource {
        /// The user did something other than speak, such as clicking a button.
        /// Omnio treats it as already done.
        User => "user",
        /// Something changed elsewhere, such as a background job finishing.
        /// Also carries instructions given during the interaction.
        System => "system",
    }
}

/// Who speaks first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Opening {
    /// Omnio waits for the user. What the server does when no opening is set.
    User,
    /// Omnio speaks first: `text` word for word, or its own words without one.
    Agent {
        /// At most 1000 characters, in the initial language.
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
}

impl Opening {
    /// Omnio opens in its own words, from the instructions and the state.
    pub fn agent() -> Self {
        Self::Agent { text: None }
    }

    /// Omnio opens with exactly this text.
    pub fn agent_says(text: impl Into<String>) -> Self {
        Self::Agent { text: Some(text.into()) }
    }
}

/// A tool the connected client runs. Omnio's call arrives as
/// [`InteractionMessage::ToolCall`](crate::InteractionMessage::ToolCall).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct FunctionTool {
    /// 1 to 64 letters, digits, `_`, `.` and `-`.
    pub name: String,
    /// Tells Omnio what the tool does and when to call it. At most 1024
    /// characters.
    pub description: String,
    /// JSON Schema of the arguments, an object schema.
    pub parameters: serde_json::Value,
    /// How long the server waits for the result. 60 when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u32>,
}

impl FunctionTool {
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        parameters: serde_json::Value,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            parameters,
            timeout_seconds: None,
        }
    }

    pub fn with_timeout_seconds(mut self, seconds: u32) -> Self {
        self.timeout_seconds = Some(seconds);
        self
    }
}

/// The endpoint behind a tool Soniox runs itself. The URL and the header
/// values can carry credentials, so `{:?}` prints neither.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct RemoteEndpoint {
    /// A public HTTPS URL.
    #[serde(serialize_with = "exposed")]
    pub url: SecretString,
    /// Sent with every call. Only `Authorization` and `X-*` are allowed, and
    /// `X-Soniox-*` is reserved.
    #[serde(skip_serializing_if = "BTreeMap::is_empty", serialize_with = "exposed_values")]
    pub headers: BTreeMap<String, SecretString>,
    /// 1 to 30. 10 when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u32>,
    /// Add `X-Soniox-Interaction-Id` and `X-Soniox-Client-Reference-Id` to
    /// every call.
    #[serde(skip_serializing_if = "is_false")]
    pub send_session_headers: bool,
}

impl RemoteEndpoint {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into().into(),
            headers: BTreeMap::new(),
            timeout_seconds: None,
            send_session_headers: false,
        }
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<SecretString>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    pub fn with_timeout_seconds(mut self, seconds: u32) -> Self {
        self.timeout_seconds = Some(seconds);
        self
    }

    pub fn with_session_headers(mut self, on: bool) -> Self {
        self.send_session_headers = on;
        self
    }
}

fn exposed<S: Serializer>(secret: &SecretString, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(secret.expose_secret())
}

fn exposed_values<S: Serializer>(
    secrets: &BTreeMap<String, SecretString>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(secrets.iter().map(|(name, value)| (name, value.expose_secret())))
}

/// Something Omnio can call. Calls run in the background: the conversation
/// goes on while one is out.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum InteractionTool {
    /// Run by the client that holds the connection.
    Function(FunctionTool),
    /// Run by Soniox, which posts the arguments to the endpoint as JSON.
    Webhook {
        name: String,
        description: String,
        parameters: serde_json::Value,
        #[serde(flatten)]
        endpoint: RemoteEndpoint,
    },
    /// A remote MCP server, whose tools Soniox discovers and runs. Omnio sees
    /// each as `{server_label}_{tool}`.
    Mcp {
        server_label: String,
        #[serde(flatten)]
        endpoint: RemoteEndpoint,
        /// The server's tools to offer. `None` offers all of them.
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_tools: Option<Vec<String>>,
    },
}

impl From<FunctionTool> for InteractionTool {
    fn from(tool: FunctionTool) -> Self {
        Self::Function(tool)
    }
}

/// How a tool call finished.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolStatus {
    Ok,
    /// The call failed or timed out.
    Error,
    /// The interaction ended while the call was running.
    Cancelled,
    #[default]
    #[serde(other)]
    Unknown,
}

/// One item of a conversation, as a stored transcript lists it and as
/// [`InteractionConfig::history`] takes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum TranscriptItem {
    UserInput {
        text: String,
        /// Typed rather than spoken.
        #[serde(default)]
        typed: bool,
    },
    /// What Omnio said, cut to what the user heard.
    AgentOutput {
        text: String,
    },
    /// Omnio considered responding and stayed silent.
    AgentSilence,
    /// The user interrupted the output before this item.
    Interruption,
    Event {
        content: String,
        source: EventSource,
    },
    ToolCall {
        call_id: ToolCallId,
        name: String,
        /// The arguments Omnio chose, as JSON text.
        arguments: String,
    },
    ToolResult {
        call_id: ToolCallId,
        output: String,
        status: ToolStatus,
    },
    /// An item this crate does not know. Not accepted back as history.
    #[serde(other)]
    Unknown,
}

/// Configuration of a new interaction, the same over the websocket and REST.
///
/// Value ranges are not checked here: the server rejects a bad value with an
/// error whose `validation_errors` name the field.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct InteractionConfig {
    pub model: String,
    /// Omnio's role, rules and procedures. Shares 32,000 characters with
    /// `tools`. Write it in English whatever language the user speaks.
    pub instructions: String,
    /// A stock voice of the model, or the id of a cloned voice.
    pub voice: String,
    /// Speaking rate multiplier, 0.7 to 1.3.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub opening: Option<Opening>,
    /// At most 64, of which at most 8 MCP servers.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<InteractionTool>,
    /// What the application shows as the conversation starts, by name. See
    /// [`crate::InteractionSink::send_state`].
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub initial_state: BTreeMap<String, Option<String>>,
    /// An earlier conversation to continue. At most 500 items. To continue an
    /// interaction Soniox still stores, resume it instead.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<TranscriptItem>,
    /// The user's IANA time zone. UTC when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// The languages the user is expected to speak, at most 20. They do not
    /// restrict what Omnio understands.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub language_hints: Vec<String>,
    /// The language Omnio opens in. The first hint when unset, or English.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_language: Option<String>,
    /// Hold the initial language instead of following the user.
    #[serde(skip_serializing_if = "is_false")]
    pub single_language: bool,
    /// Names and terms the user may say. Omnio has no translation, so
    /// `translation_terms` must stay empty.
    #[serde(skip_serializing_if = "Context::is_empty")]
    pub recognition_context: Context,
    /// Accept [`crate::InteractionSink::send_user_text`].
    #[serde(skip_serializing_if = "is_false")]
    pub typing_enabled: bool,
    /// Accept events with [`EventSource::User`].
    #[serde(skip_serializing_if = "is_false")]
    pub user_events_enabled: bool,
    /// Accept events with [`EventSource::System`].
    #[serde(skip_serializing_if = "is_false")]
    pub system_events_enabled: bool,
    /// A raw format, or `Auto` for any container. `pcm_s16le` when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_audio_format: Option<AudioFormat>,
    /// 8000, 16000, 24000, 44100 or 48000. 16000 when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_sample_rate: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_num_channels: Option<u16>,
    /// `pcm_s16le` when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_audio_format: Option<InteractionAudioFormat>,
    /// 24000 when unset, 8000 for `mulaw` and `alaw`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_sample_rate: Option<u32>,
    /// Ask for character-to-audio alignment on Omnio's speech.
    #[serde(skip_serializing_if = "is_false")]
    pub return_timestamps: bool,
    /// Whether the server removes noise and other voices from the user's
    /// audio. The model's default when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voice_isolation_enabled: Option<bool>,
    /// Between one second and two hours. One hour when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_duration_ms: Option<u32>,
    /// A tracking id echoed in listings and usage logs. At most 256
    /// characters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_reference_id: Option<String>,
}

impl InteractionConfig {
    /// The audio formats stay at the server's defaults: 16 kHz mono
    /// `pcm_s16le` in, 24 kHz `pcm_s16le` out.
    pub fn new(
        model: impl Into<String>,
        voice: impl Into<String>,
        instructions: impl Into<String>,
    ) -> Self {
        Self {
            model: model.into(),
            instructions: instructions.into(),
            voice: voice.into(),
            speed: None,
            opening: None,
            tools: Vec::new(),
            initial_state: BTreeMap::new(),
            history: Vec::new(),
            timezone: None,
            language_hints: Vec::new(),
            initial_language: None,
            single_language: false,
            recognition_context: Context::default(),
            typing_enabled: false,
            user_events_enabled: false,
            system_events_enabled: false,
            input_audio_format: None,
            input_sample_rate: None,
            input_num_channels: None,
            output_audio_format: None,
            output_sample_rate: None,
            return_timestamps: false,
            voice_isolation_enabled: None,
            max_duration_ms: None,
            client_reference_id: None,
        }
    }

    pub fn with_speed(mut self, speed: f32) -> Self {
        self.speed = Some(speed);
        self
    }

    pub fn with_opening(mut self, opening: Opening) -> Self {
        self.opening = Some(opening);
        self
    }

    /// Add one tool.
    pub fn with_tool(mut self, tool: impl Into<InteractionTool>) -> Self {
        self.tools.push(tool.into());
        self
    }

    /// Set one named value of the initial state.
    pub fn with_state(mut self, name: impl Into<String>, content: impl Into<String>) -> Self {
        self.initial_state.insert(name.into(), Some(content.into()));
        self
    }

    pub fn with_history(mut self, history: Vec<TranscriptItem>) -> Self {
        self.history = history;
        self
    }

    pub fn with_timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    pub fn with_language_hints(mut self, hints: Vec<String>) -> Self {
        self.language_hints = hints;
        self
    }

    pub fn with_initial_language(mut self, language: impl Into<String>) -> Self {
        self.initial_language = Some(language.into());
        self
    }

    pub fn with_single_language(mut self, on: bool) -> Self {
        self.single_language = on;
        self
    }

    pub fn with_recognition_context(mut self, context: Context) -> Self {
        self.recognition_context = context;
        self
    }

    pub fn with_typing(mut self, on: bool) -> Self {
        self.typing_enabled = on;
        self
    }

    pub fn with_user_events(mut self, on: bool) -> Self {
        self.user_events_enabled = on;
        self
    }

    pub fn with_system_events(mut self, on: bool) -> Self {
        self.system_events_enabled = on;
        self
    }

    /// Declare a raw input format with its sample rate and channel count.
    pub fn with_raw_input(mut self, format: AudioFormat, sample_rate: u32, channels: u16) -> Self {
        self.input_audio_format = Some(format);
        self.input_sample_rate = Some(sample_rate);
        self.input_num_channels = Some(channels);
        self
    }

    /// Send audio in a container, which the server detects.
    pub fn with_container_input(mut self) -> Self {
        self.input_audio_format = Some(AudioFormat::Auto);
        self.input_sample_rate = None;
        self.input_num_channels = None;
        self
    }

    pub fn with_output(mut self, format: InteractionAudioFormat, sample_rate: u32) -> Self {
        self.output_audio_format = Some(format);
        self.output_sample_rate = Some(sample_rate);
        self
    }

    pub fn with_timestamps(mut self, on: bool) -> Self {
        self.return_timestamps = on;
        self
    }

    pub fn with_voice_isolation(mut self, on: bool) -> Self {
        self.voice_isolation_enabled = Some(on);
        self
    }

    pub fn with_max_duration_ms(mut self, ms: u32) -> Self {
        self.max_duration_ms = Some(ms);
        self
    }

    pub fn with_client_reference_id(mut self, id: impl Into<String>) -> Self {
        self.client_reference_id = Some(id.into());
        self
    }

    /// Catch the mistakes this crate's shared types make possible and the
    /// server cannot name in the caller's terms.
    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(format) = self.input_audio_format
            && !format.is_raw()
            && format != AudioFormat::Auto
        {
            return Err(Error::InvalidInput(format!(
                "an interaction takes container audio as {}, not as {format}",
                AudioFormat::Auto
            )));
        }
        if !self.recognition_context.translation_terms.is_empty() {
            return Err(Error::InvalidInput(
                "an interaction does not translate, so translation_terms must be empty".into(),
            ));
        }
        if self.history.contains(&TranscriptItem::Unknown) {
            return Err(Error::InvalidInput(
                "history holds an item this crate does not know".into(),
            ));
        }
        Ok(())
    }
}

/// What a resumed interaction changes. Everything unset, and everything not
/// listed here, comes from the interaction it continues, except the state,
/// which is not inherited.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[non_exhaustive]
pub struct ResumeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub opening: Option<Opening>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub typing_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_events_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_events_enabled: Option<bool>,
    /// The state of the application now. `None` as a value clears that name.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub initial_state: BTreeMap<String, Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_duration_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_reference_id: Option<String>,
}

impl ResumeConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_opening(mut self, opening: Opening) -> Self {
        self.opening = Some(opening);
        self
    }

    pub fn with_timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    pub fn with_speed(mut self, speed: f32) -> Self {
        self.speed = Some(speed);
        self
    }

    pub fn with_typing(mut self, on: bool) -> Self {
        self.typing_enabled = Some(on);
        self
    }

    pub fn with_user_events(mut self, on: bool) -> Self {
        self.user_events_enabled = Some(on);
        self
    }

    pub fn with_system_events(mut self, on: bool) -> Self {
        self.system_events_enabled = Some(on);
        self
    }

    pub fn with_state(mut self, name: impl Into<String>, content: Option<String>) -> Self {
        self.initial_state.insert(name.into(), content);
        self
    }

    pub fn with_max_duration_ms(mut self, ms: u32) -> Self {
        self.max_duration_ms = Some(ms);
        self
    }

    pub fn with_client_reference_id(mut self, id: impl Into<String>) -> Self {
        self.client_reference_id = Some(id.into());
        self
    }
}

/// Why an interaction ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EndReason {
    /// The client sent `stop`.
    ClientStop,
    /// The connection closed, or stopped answering pings, without a `stop`.
    ClientDisconnect,
    /// The client did not read its messages fast enough.
    ClientStalled,
    MaxDuration,
    /// The conversation outgrew the model. Resuming cannot help.
    ContextLimitExceeded,
    /// The client sent something the interaction cannot go on after.
    InvalidRequest,
    /// The tools could not be set up, e.g. an MCP server did not answer.
    ToolSetupFailed,
    ServerError,
    ServerShutdown,
    /// No client connected in time.
    NeverConnected,
    #[default]
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn config() -> InteractionConfig {
        InteractionConfig::new("omnio-v1", "Emma", "You help.")
    }

    #[test]
    fn a_config_serializes_only_what_is_set() {
        assert_eq!(
            serde_json::to_value(config()).unwrap(),
            json!({"model": "omnio-v1", "voice": "Emma", "instructions": "You help."})
        );
    }

    #[test]
    fn every_option_goes_out_under_its_documented_name() {
        let config = config()
            .with_speed(1.25)
            .with_opening(Opening::agent_says("Hi."))
            .with_state("page", "Notes")
            .with_timezone("Europe/Budapest")
            .with_language_hints(vec!["hu".into(), "en".into()])
            .with_initial_language("hu")
            .with_single_language(true)
            .with_recognition_context(Context::default().with_terms(vec!["Kovács".into()]))
            .with_typing(true)
            .with_user_events(true)
            .with_system_events(true)
            .with_raw_input(AudioFormat::PcmS16Le, 16_000, 1)
            .with_output(InteractionAudioFormat::PcmS16Le, 24_000)
            .with_timestamps(true)
            .with_voice_isolation(false)
            .with_max_duration_ms(60_000)
            .with_client_reference_id("chat-7");
        assert_eq!(
            serde_json::to_value(&config).unwrap(),
            json!({
                "model": "omnio-v1",
                "voice": "Emma",
                "instructions": "You help.",
                "speed": 1.25,
                "opening": {"mode": "agent", "text": "Hi."},
                "initial_state": {"page": "Notes"},
                "timezone": "Europe/Budapest",
                "language_hints": ["hu", "en"],
                "initial_language": "hu",
                "single_language": true,
                "recognition_context": {"terms": ["Kovács"]},
                "typing_enabled": true,
                "user_events_enabled": true,
                "system_events_enabled": true,
                "input_audio_format": "pcm_s16le",
                "input_sample_rate": 16_000,
                "input_num_channels": 1,
                "output_audio_format": "pcm_s16le",
                "output_sample_rate": 24_000,
                "return_timestamps": true,
                "voice_isolation_enabled": false,
                "max_duration_ms": 60_000,
                "client_reference_id": "chat-7",
            })
        );
    }

    #[test]
    fn an_opening_names_who_speaks_first() {
        let wire = |opening: Opening| serde_json::to_value(opening).unwrap();
        assert_eq!(wire(Opening::User), json!({"mode": "user"}));
        assert_eq!(wire(Opening::agent()), json!({"mode": "agent"}));
    }

    #[test]
    fn each_kind_of_tool_serializes_flat_with_its_type() {
        let schema = json!({"type": "object", "properties": {}});
        let config = config()
            .with_tool(FunctionTool::new("open", "Open a page.", schema.clone()))
            .with_tool(InteractionTool::Webhook {
                name: "find".into(),
                description: "Find.".into(),
                parameters: schema.clone(),
                endpoint: RemoteEndpoint::new("https://hooks.test/find")
                    .with_header("Authorization", "Bearer sk-hook")
                    .with_timeout_seconds(5)
                    .with_session_headers(true),
            })
            .with_tool(InteractionTool::Mcp {
                server_label: "crm".into(),
                endpoint: RemoteEndpoint::new("https://mcp.test/mcp"),
                allowed_tools: Some(vec!["lookup".into()]),
            });
        let tools: Value = serde_json::to_value(&config).unwrap()["tools"].take();
        assert_eq!(
            tools,
            json!([
                {"type": "function", "name": "open", "description": "Open a page.",
                 "parameters": schema},
                {"type": "webhook", "name": "find", "description": "Find.", "parameters": schema,
                 "url": "https://hooks.test/find", "headers": {"Authorization": "Bearer sk-hook"},
                 "timeout_seconds": 5, "send_session_headers": true},
                {"type": "mcp", "server_label": "crm", "url": "https://mcp.test/mcp",
                 "allowed_tools": ["lookup"]},
            ])
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("sk-hook") && !debug.contains("hooks.test"), "{debug}");
    }

    #[test]
    fn a_transcript_item_goes_back_as_history_the_way_it_came() {
        let wire = json!([
            {"type": "user_input", "text": "Move it.", "typed": false},
            {"type": "agent_output", "text": "Sure."},
            {"type": "agent_silence"},
            {"type": "interruption"},
            {"type": "event", "content": "Clicked.", "source": "user"},
            {"type": "tool_call", "call_id": "c-1", "name": "open", "arguments": "{}"},
            {"type": "tool_result", "call_id": "c-1", "output": "Opened.", "status": "ok"},
        ]);
        let items: Vec<TranscriptItem> = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&items).unwrap(), wire);
    }

    #[test]
    fn an_unknown_transcript_item_decodes_but_is_refused_as_history() {
        let item: TranscriptItem =
            serde_json::from_str(r#"{"type":"something_new","x":1}"#).unwrap();
        assert_eq!(item, TranscriptItem::Unknown);
        let config = config().with_history(vec![item]);
        assert!(matches!(config.validate(), Err(Error::InvalidInput(_))));
    }

    #[test]
    fn a_named_container_format_and_translation_terms_are_refused() {
        let mut webm = config();
        webm.input_audio_format = Some(AudioFormat::Webm);
        assert!(matches!(webm.validate(), Err(Error::InvalidInput(_))));
        assert!(config().with_container_input().validate().is_ok());

        let terms = Context::default().with_translation_term("a", "b");
        let config = config().with_recognition_context(terms);
        assert!(matches!(config.validate(), Err(Error::InvalidInput(_))));
    }

    #[test]
    fn a_resume_sends_only_its_changes_and_can_clear_a_state() {
        let resume = ResumeConfig::new().with_opening(Opening::agent()).with_state("draft", None);
        assert_eq!(
            serde_json::to_value(&resume).unwrap(),
            json!({"opening": {"mode": "agent"}, "initial_state": {"draft": null}})
        );
        assert_eq!(serde_json::to_value(ResumeConfig::new()).unwrap(), json!({}));
    }
}
