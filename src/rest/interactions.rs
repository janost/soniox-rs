use chrono::{DateTime, Utc};
use futures_util::stream::BoxStream;
use reqwest::Method;
use secrecy::SecretString;
use serde::{Deserialize, Serialize};

use super::{Page, empty, json, page_query, paginate};
use crate::Client;
use crate::error::Result;
use crate::interaction::{EndReason, InteractionConfig, ResumeConfig, TranscriptItem};
use crate::types::{InteractionId, wire_enum};

wire_enum! {
    /// How the client of an interaction created over REST will connect.
    pub enum InteractionTransport {
        /// What the server assumes when none is set.
        Websocket => "websocket",
        /// The server fixes the audio formats. This crate has no WebRTC
        /// client; use this for a browser that has one.
        Webrtc => "webrtc",
    }
}

wire_enum! {
    /// The order of a transcript listing.
    pub enum TranscriptSort {
        OldestFirst => "sequence_asc",
        NewestFirst => "sequence_desc",
    }
}

/// An interaction to create for another client to join.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct CreateInteraction {
    #[serde(flatten)]
    pub config: InteractionConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<InteractionTransport>,
    /// How long the client has to connect: one second to one hour, a minute
    /// when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u32>,
}

impl CreateInteraction {
    pub fn new(config: InteractionConfig) -> Self {
        Self { config, transport: None, connect_timeout_ms: None }
    }

    pub fn with_transport(mut self, transport: InteractionTransport) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn with_connect_timeout_ms(mut self, ms: u32) -> Self {
        self.connect_timeout_ms = Some(ms);
        self
    }
}

/// An ended interaction to continue, for another client to join.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[non_exhaustive]
pub struct ResumeInteraction {
    #[serde(flatten)]
    pub config: ResumeConfig,
    /// See [`CreateInteraction::connect_timeout_ms`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u32>,
}

impl ResumeInteraction {
    pub fn new(config: ResumeConfig) -> Self {
        Self { config, connect_timeout_ms: None }
    }

    pub fn with_connect_timeout_ms(mut self, ms: u32) -> Self {
        self.connect_timeout_ms = Some(ms);
        self
    }
}

/// A TURN server, in the shape of an `RTCPeerConnection` entry.
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct IceServer {
    #[serde(default)]
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub credential: Option<SecretString>,
}

/// What a client needs to join an interaction. A Rust client passes it to
/// [`InteractionSession::join`](crate::InteractionSession::join). `{:?}` does
/// not print the key.
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct InteractionGrant {
    pub interaction_id: InteractionId,
    #[serde(default)]
    pub model: String,
    /// Names the interaction, so use it as given.
    pub ws_url: String,
    /// Admits one connection, to this interaction.
    pub temp_api_key: SecretString,
    #[serde(default)]
    pub max_duration_ms: u64,
    /// When the key stops working. An interaction nobody joined by then ends
    /// unbilled.
    pub expires_at: Option<DateTime<Utc>>,
    pub resumed_from: Option<InteractionId>,
    /// Where to send the SDP offer, with [`InteractionTransport::Webrtc`].
    pub webrtc_url: Option<String>,
    pub ice_servers: Option<Vec<IceServer>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum InteractionStatus {
    /// Running, or still waiting for its client.
    InProgress,
    Completed,
    Error,
    /// No client connected in time.
    Rejected,
    #[default]
    #[serde(other)]
    Unknown,
}

/// A stored interaction. Soniox keeps it, with its transcript, for 30 days
/// after it ends.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[non_exhaustive]
pub struct Interaction {
    #[serde(rename = "interaction_id")]
    pub id: InteractionId,
    #[serde(default)]
    pub model: String,
    pub created_at: Option<DateTime<Utc>>,
    pub connected_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    /// The connected time, which is what is billed.
    pub duration_ms: Option<u64>,
    pub max_duration_ms: Option<u64>,
    #[serde(default)]
    pub status: InteractionStatus,
    pub end_reason: Option<EndReason>,
    pub end_reason_message: Option<String>,
    pub client_reference_id: Option<String>,
    /// The interaction this one continues.
    pub resumed_from: Option<InteractionId>,
    /// The configuration as the server stored it, defaults filled in and tool
    /// secrets masked. Only from [`Interactions::get`].
    pub config: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct InteractionsPage {
    #[serde(default)]
    interactions: Vec<Interaction>,
    next_page_cursor: Option<String>,
}

#[derive(Deserialize)]
struct TranscriptPage {
    #[serde(default)]
    transcript: Vec<TranscriptItem>,
    next_page_cursor: Option<String>,
}

/// Omnio interactions over REST: creating one for another client to join, and
/// reading or deleting stored ones. Get one from [`Client::interactions`].
///
/// To hold the conversation from this process, use
/// [`Client::connect_interaction`] instead.
#[derive(Debug, Clone, Copy)]
pub struct Interactions<'a> {
    client: &'a Client,
}

impl<'a> Interactions<'a> {
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// Create an interaction and the key one client joins it with.
    pub async fn create(&self, request: &CreateInteraction) -> Result<InteractionGrant> {
        request.config.validate()?;
        json(self.client.request(Method::POST, &["interactions"])?.json(request)).await
    }

    /// Continue an ended interaction in a new one. Fails with a `409` of type
    /// `interaction_in_progress` until the old one has ended, which can take a
    /// moment after its client is gone.
    pub async fn resume(
        &self,
        id: &InteractionId,
        request: &ResumeInteraction,
    ) -> Result<InteractionGrant> {
        let path = ["interactions", id.as_str(), "resume"];
        json(self.client.request(Method::POST, &path)?.json(request)).await
    }

    pub async fn get(&self, id: &InteractionId) -> Result<Interaction> {
        json(self.client.request(Method::GET, &["interactions", id.as_str()])?).await
    }

    /// One page of interactions, newest first. `limit` is at most 1000.
    pub async fn list(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<Interaction>> {
        let request = self.client.request(Method::GET, &["interactions"])?;
        let page: InteractionsPage = json(request.query(&page_query(limit, cursor))).await?;
        Ok(Page { items: page.interactions, next_page_cursor: page.next_page_cursor })
    }

    /// Every stored interaction, fetched page by page as the stream is
    /// consumed.
    pub fn list_all(&self) -> BoxStream<'a, Result<Interaction>> {
        let interactions = *self;
        paginate(move |cursor| async move { interactions.list(None, cursor.as_deref()).await })
    }

    /// One page of the transcript of an ended interaction. It holds that
    /// interaction's own items; follow `resumed_from` for what came before.
    /// `limit` is at most 1000. The first page settles `limit` and `sort`.
    pub async fn transcript(
        &self,
        id: &InteractionId,
        sort: TranscriptSort,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<TranscriptItem>> {
        let request = self
            .client
            .request(Method::GET, &["interactions", id.as_str(), "transcript"])?
            .query(&[("sort", sort.as_str())])
            .query(&page_query(limit, cursor));
        let page: TranscriptPage = json(request).await?;
        Ok(Page { items: page.transcript, next_page_cursor: page.next_page_cursor })
    }

    /// The whole transcript, oldest item first, fetched page by page as the
    /// stream is consumed.
    pub fn transcript_all(&self, id: &'a InteractionId) -> BoxStream<'a, Result<TranscriptItem>> {
        let interactions = *self;
        paginate(move |cursor| async move {
            interactions.transcript(id, TranscriptSort::OldestFirst, None, cursor.as_deref()).await
        })
    }

    /// Delete an ended interaction and its transcript. The server refuses
    /// with a `409` while it runs, and when another interaction continues it.
    pub async fn delete(&self, id: &InteractionId) -> Result<()> {
        empty(self.client.request(Method::DELETE, &["interactions", id.as_str()])?).await
    }

    /// Delete an ended interaction even when others continue it. Those keep
    /// their own items and lose the ones they had from this one.
    pub async fn delete_and_detach(&self, id: &InteractionId) -> Result<()> {
        let request = self
            .client
            .request(Method::DELETE, &["interactions", id.as_str()])?
            .query(&[("detach_continuations", "true")]);
        empty(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_grant_decodes_and_keeps_its_secrets_out_of_debug() {
        let grant: InteractionGrant = serde_json::from_str(
            r#"{"interaction_id":"i-1","model":"omnio-v1","ws_url":"wss://x.test/?interaction_id=i-1",
                "temp_api_key":"temp:abc123","max_duration_ms":3600000,
                "expires_at":"2026-12-22T10:00:00Z","resumed_from":null,
                "webrtc_url":"https://x.test/offer",
                "ice_servers":[{"urls":["turn:x.test"],"username":"u","credential":"turn-secret"}]}"#,
        )
        .unwrap();
        assert_eq!(grant.interaction_id, InteractionId::from("i-1"));
        assert_eq!(grant.ice_servers.as_ref().unwrap()[0].urls, ["turn:x.test"]);
        let debug = format!("{grant:?}");
        assert!(!debug.contains("abc123") && !debug.contains("turn-secret"), "{debug}");
    }

    #[test]
    fn a_running_interaction_decodes_with_its_open_fields_null() {
        let running: Interaction = serde_json::from_str(
            r#"{"interaction_id":"i-1","model":"omnio-v1","created_at":"2026-12-22T10:00:00Z",
                "connected_at":null,"ended_at":null,"duration_ms":null,"max_duration_ms":3600000,
                "status":"in_progress","end_reason":null,"end_reason_message":null,
                "client_reference_id":null,"resumed_from":null}"#,
        )
        .unwrap();
        assert_eq!(running.status, InteractionStatus::InProgress);
        assert_eq!((running.end_reason, running.config), (None, None));
    }
}
