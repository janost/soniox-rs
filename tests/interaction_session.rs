mod support;

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use soniox::rest::InteractionGrant;
use soniox::{
    Client, EndReason, Error, EventSource, FunctionTool, InteractionConfig, InteractionId,
    InteractionMessage, InteractionSession, Opening, ResumeConfig, Timeouts,
};
use support::{ServerWs, recv_any, recv_text, send_json, spawn_mock, spawn_mock_with_headers};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;

const READY: &str = r#"{"type":"interaction_ready","interaction_id":"i-1","input_format":"pcm_s16le",
    "input_sample_rate":16000,"input_num_channels":1,"output_format":"pcm_s16le","output_sample_rate":24000}"#;
const ENDED: &str = r#"{"type":"interaction_ended","reason":"client_stop","message":null}"#;

fn client_for(url: &str) -> Client {
    Client::new("sk-test").with_interactions_url(url::Url::parse(url).unwrap())
}

fn config() -> InteractionConfig {
    InteractionConfig::new("omnio-v1", "Emma", "You help.")
}

fn value(message: &Message) -> serde_json::Value {
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

/// Take the opening message and report the interaction ready.
async fn accept(ws: &mut ServerWs) -> Message {
    let start = recv_text(ws).await;
    send_json(ws, READY).await;
    Message::Text(start.into())
}

#[tokio::test]
async fn connecting_sends_the_key_and_the_config_and_waits_for_ready() {
    let (url, server, headers) =
        spawn_mock_with_headers(|mut ws| async move { vec![accept(&mut ws).await] }).await;

    let config = config().with_opening(Opening::agent()).with_tool(FunctionTool::new(
        "open",
        "Open.",
        serde_json::json!({"type": "object"}),
    ));
    let session = client_for(&url).connect_interaction(&config).await.unwrap();
    assert_eq!(session.ready().interaction_id, InteractionId::from("i-1"));
    assert_eq!(session.ready().input_sample_rate, Some(16_000));
    assert_eq!(session.ready().output_sample_rate, 24_000);

    let auth = headers.await.unwrap().get(AUTHORIZATION).cloned().expect("an auth header");
    assert_eq!(auth.to_str().unwrap(), "Bearer sk-test");
    let create = value(&server.await.unwrap()[0]);
    assert_eq!(create["type"], "create");
    assert_eq!(create["model"], "omnio-v1");
    assert_eq!(create["opening"]["mode"], "agent");
    assert_eq!(create["tools"][0]["type"], "function");
}

#[tokio::test]
async fn resuming_names_the_ended_interaction() {
    let (url, server) = spawn_mock(|mut ws| async move { vec![accept(&mut ws).await] }).await;
    let config = ResumeConfig::new().with_opening(Opening::User);
    let _session =
        client_for(&url).resume_interaction(&InteractionId::from("i-0"), &config).await.unwrap();
    let resume = value(&server.await.unwrap()[0]);
    assert_eq!(resume["type"], "resume");
    assert_eq!(resume["interaction_id"], "i-0");
    assert_eq!(resume["opening"]["mode"], "user");
}

/// The grant's key goes on the handshake, and the server speaks first: a
/// client that joins must not send a `create` of its own.
#[tokio::test]
async fn joining_uses_the_granted_key_and_sends_no_opening_message() {
    let (url, server, headers) = spawn_mock_with_headers(|mut ws| async move {
        send_json(&mut ws, READY).await;
        vec![Message::Text(recv_text(&mut ws).await.into())]
    })
    .await;

    let grant: InteractionGrant = serde_json::from_value(serde_json::json!({
        "interaction_id": "i-1", "ws_url": url, "temp_api_key": "temp:abc",
    }))
    .unwrap();
    let session = InteractionSession::join(&grant.ws_url, &grant.temp_api_key, Timeouts::default())
        .await
        .unwrap();
    let (mut sink, _stream) = session.split();
    sink.stop().await.unwrap();

    let auth = headers.await.unwrap().get(AUTHORIZATION).cloned().expect("an auth header");
    assert_eq!(auth.to_str().unwrap(), "Bearer temp:abc");
    assert_eq!(value(&server.await.unwrap()[0])["type"], "stop");
}

#[tokio::test]
async fn a_refused_config_is_the_connect_error_with_its_field_problems() {
    let (url, server) = spawn_mock(|mut ws| async move {
        let _create = recv_text(&mut ws).await;
        send_json(
            &mut ws,
            r#"{"type":"error","error_code":400,"error_type":"invalid_request",
                "error_message":"Invalid request.","more_info":"x",
                "validation_errors":[{"error_type":"value_error","location":"voice","message":"Unknown voice"}]}"#,
        )
        .await;
        vec![]
    })
    .await;

    let err = client_for(&url).connect_interaction(&config()).await.err().expect("refused");
    let api = err.api().expect("an API error");
    assert_eq!(api.code, 400);
    assert_eq!(api.validation_errors[0].location, "voice");
    let _ = server.await.unwrap();
}

#[tokio::test]
async fn an_interaction_that_never_becomes_ready_gives_up() {
    let (url, server) = spawn_mock(|mut ws| async move {
        let _create = recv_text(&mut ws).await;
        // Hold the socket until the client gives up on it.
        while let Some(Ok(_)) = ws.next().await {}
        vec![]
    })
    .await;

    let timeouts = Timeouts { request: Duration::from_millis(100), ..Timeouts::default() };
    let client = client_for(&url).with_timeouts(timeouts);
    let err = client.connect_interaction(&config()).await.err().expect("no ready message");
    assert!(matches!(err, Error::Timeout(_)), "got {err:?}");
    let _ = server.await.unwrap();
}

#[tokio::test]
async fn a_tool_call_is_answered_and_the_interaction_ends_cleanly() {
    let (url, server) = spawn_mock(|mut ws| async move {
        accept(&mut ws).await;
        send_json(
            &mut ws,
            r#"{"type":"tool_call","call_id":"c-1","name":"open","arguments":"{\"page\":\"notes\"}"}"#,
        )
        .await;
        let result = recv_text(&mut ws).await;
        let stop = recv_text(&mut ws).await;
        send_json(&mut ws, ENDED).await;
        vec![Message::Text(result.into()), Message::Text(stop.into())]
    })
    .await;

    let session = client_for(&url).connect_interaction(&config()).await.unwrap();
    let (mut sink, mut stream) = session.split();
    let Some(Ok(InteractionMessage::ToolCall(call))) = stream.next().await else {
        panic!("expected a tool call");
    };
    assert_eq!((call.name.as_str(), call.arguments.as_str()), ("open", r#"{"page":"notes"}"#));
    sink.send_tool_result(&call.call_id, Ok("Opened.")).await.unwrap();
    sink.stop().await.unwrap();

    let ended = stream.next().await.unwrap().unwrap();
    assert!(matches!(
        ended,
        InteractionMessage::InteractionEnded { reason: EndReason::ClientStop, .. }
    ));
    assert!(stream.next().await.is_none(), "a close after the end is not an error");

    let sent = server.await.unwrap();
    assert_eq!(value(&sent[0])["call_id"], "c-1");
    assert_eq!(value(&sent[0])["result"], "Opened.");
    assert_eq!(value(&sent[1])["type"], "stop");
}

/// One `done` per output is the protocol's rule, and a player that is stopped
/// as its last buffer drains reports twice.
#[tokio::test]
async fn an_outputs_final_position_goes_out_once() {
    let (url, server) = spawn_mock(|mut ws| async move {
        accept(&mut ws).await;
        let mut sent = Vec::new();
        while let Some(Ok(message @ Message::Text(_))) = ws.next().await {
            sent.push(message);
        }
        sent
    })
    .await;

    let session = client_for(&url).connect_interaction(&config()).await.unwrap();
    let (mut sink, stream) = session.split();
    sink.report_position(4, Duration::from_millis(250), false).await.unwrap();
    sink.report_position(4, Duration::from_millis(400), true).await.unwrap();
    sink.report_position(4, Duration::from_millis(400), true).await.unwrap();
    sink.report_position(5, Duration::ZERO, true).await.unwrap();
    drop((sink, stream));

    let sent: Vec<_> = server.await.unwrap().iter().map(value).collect();
    assert_eq!(
        sent,
        [
            serde_json::json!({"type":"position","output_index":4,"played_s":0.25,"done":false}),
            serde_json::json!({"type":"position","output_index":4,"played_s":0.4,"done":true}),
            serde_json::json!({"type":"position","output_index":5,"played_s":0.0,"done":true}),
        ]
    );
}

#[tokio::test]
async fn audio_goes_out_as_binary_and_an_oversized_frame_is_refused() {
    let (url, server) = spawn_mock(|mut ws| async move {
        accept(&mut ws).await;
        vec![recv_any(&mut ws).await, recv_any(&mut ws).await]
    })
    .await;

    let session = client_for(&url).connect_interaction(&config()).await.unwrap();
    let (mut sink, _stream) = session.split();
    // The server would end the whole interaction over this one.
    let oversized = sink.send_audio(vec![0; 65_537]).await;
    assert!(matches!(oversized, Err(Error::InvalidInput(_))));
    sink.send_audio(vec![1, 2, 3, 4]).await.unwrap();
    sink.send_event(EventSource::System, "Paid.", true).await.unwrap();

    let sent = server.await.unwrap();
    assert_eq!(sent[0], Message::Binary(vec![1, 2, 3, 4].into()));
    assert_eq!(value(&sent[1])["allow_interrupting_user"], true);
}

/// The server follows a fatal error with `interaction_ended` and a close.
#[tokio::test]
async fn a_fatal_error_is_followed_by_the_end_and_nothing_else() {
    let (url, server) = spawn_mock(|mut ws| async move {
        accept(&mut ws).await;
        send_json(
            &mut ws,
            r#"{"type":"error","error_code":500,"error_type":"internal_error","error_message":"x","more_info":"y"}"#,
        )
        .await;
        send_json(&mut ws, r#"{"type":"interaction_ended","reason":"server_error","message":null}"#)
            .await;
        ws.close(None).await.unwrap();
        vec![]
    })
    .await;

    let session = client_for(&url).connect_interaction(&config()).await.unwrap();
    let (_sink, mut stream) = session.split();
    let err = stream.next().await.unwrap().expect_err("the error message");
    assert!(err.is_retryable(), "{err:?}");
    assert!(matches!(
        stream.next().await,
        Some(Ok(InteractionMessage::InteractionEnded { reason: EndReason::ServerError, .. }))
    ));
    assert!(stream.next().await.is_none());
    let _ = server.await.unwrap();
}

#[tokio::test]
async fn a_connection_lost_mid_conversation_is_an_error_not_a_quiet_end() {
    let (url, server) = spawn_mock(|mut ws| async move {
        accept(&mut ws).await;
        send_json(&mut ws, r#"{"type":"agent_mood"}"#).await;
        ws.flush().await.unwrap();
        // Dropped without a close frame, as a dead network would.
        vec![]
    })
    .await;

    let session = client_for(&url).connect_interaction(&config()).await.unwrap();
    let (_sink, mut stream) = session.split();
    assert_eq!(stream.next().await.unwrap().unwrap(), InteractionMessage::Unknown);
    let err = stream.next().await.expect("an error").expect_err("the drop");
    assert!(err.is_retryable(), "{err:?}");
    assert!(stream.next().await.is_none(), "the error is reported once");
    let _ = server.await.unwrap();
}
