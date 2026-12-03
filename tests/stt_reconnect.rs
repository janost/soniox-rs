//! A realtime STT stream with reconnect on, against a mock that plays the
//! server's side of the protocol over several connections.

mod support;

use std::time::Duration;

use futures_util::StreamExt;
use soniox::{Client, Error, Event, EventStream, SttConfig};
use support::{ServerWs, recv_text, send_json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

/// Bounds every wait, so a protocol mistake fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(10);

struct Server {
    listener: TcpListener,
    url: String,
}

impl Server {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/", listener.local_addr().unwrap());
        Self { listener, url }
    }

    async fn accept(&self) -> ServerWs {
        let (tcp, _) = tokio::time::timeout(WAIT, self.listener.accept())
            .await
            .expect("the client dialled")
            .unwrap();
        tokio_tungstenite::accept_async(tcp).await.unwrap()
    }

    /// Accept the session, read its config, and hand it the token.
    async fn open(&self) -> (ServerWs, serde_json::Value) {
        let mut ws = self.accept().await;
        let config: serde_json::Value = serde_json::from_str(&recv_text(&mut ws).await).unwrap();
        let token = serde_json::json!({
            "type": "reconnect",
            "reconnect_token": "token-1",
            "reconnect_url": self.url,
        });
        send_json(&mut ws, &token.to_string()).await;
        (ws, config)
    }
}

/// The next frame that is not one of the client's pings.
async fn next_frame(ws: &mut ServerWs) -> Option<Message> {
    loop {
        let frame = tokio::time::timeout(WAIT, ws.next()).await.expect("a frame in time")?;
        match frame {
            Ok(Message::Text(text)) if text.contains(r#""type":"ping""#) => continue,
            Ok(message) => return Some(message),
            Err(_) => return None,
        }
    }
}

/// Answer the takeover the client presents, after checking what it presented.
async fn take_over(server: &Server, token: &str, last_seq: u64, reply: &str) -> ServerWs {
    let mut ws = server.accept().await;
    let request: serde_json::Value = serde_json::from_str(&recv_text(&mut ws).await).unwrap();
    assert_eq!(
        request,
        serde_json::json!({"type": "reconnect", "reconnect_token": token, "last_seq": last_seq})
    );
    send_json(&mut ws, reply).await;
    ws
}

fn config() -> SttConfig {
    SttConfig::pcm_s16le("stt-rt-v6", 16_000, 1).with_reconnect(true)
}

async fn next(events: &mut EventStream) -> Option<Result<Event, Error>> {
    tokio::time::timeout(WAIT, events.next()).await.expect("an event in time")
}

fn text(event: &Event) -> String {
    event.tokens.iter().map(|t| t.text.as_str()).collect()
}

#[tokio::test]
async fn a_dropped_stream_is_continued_with_nothing_lost_or_repeated() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let (mut ws, config) = server.open().await;
        assert_eq!(config["enable_reconnect"], true);
        send_json(&mut ws, r#"{"seq":1,"tokens":[{"text":"a","is_final":true}]}"#).await;
        assert_eq!(next_frame(&mut ws).await, Some(Message::Binary(vec![1].into())));
        assert_eq!(next_frame(&mut ws).await, Some(Message::Binary(vec![2].into())));
        drop(ws); // No close frame: the connection just goes.

        // Only the first chunk arrived, so the second is sent again.
        let reply = r#"{"type":"reconnected","reconnect_token":"token-2","last_request":1}"#;
        let mut ws = take_over(&server, "token-1", 1, reply).await;
        assert_eq!(next_frame(&mut ws).await, Some(Message::Binary(vec![2].into())));
        send_json(&mut ws, r#"{"seq":1,"tokens":[{"text":"a","is_final":true}]}"#).await;
        send_json(&mut ws, r#"{"seq":2,"tokens":[{"text":"b","is_final":true}],"finished":true}"#)
            .await;
        match next_frame(&mut ws).await {
            Some(Message::Close(Some(frame))) => assert_eq!(frame.code, CloseCode::Normal),
            other => panic!("expected the 1000 close, got {other:?}"),
        }
    });

    let (mut sink, mut events) = client.connect_stt(&config()).await.unwrap().split();
    sink.send_audio(vec![1]).await.unwrap();
    sink.send_audio(vec![2]).await.unwrap();

    assert_eq!(text(&next(&mut events).await.unwrap().unwrap()), "a");
    let repaired = next(&mut events).await.unwrap().unwrap();
    assert!(repaired.reconnected && repaired.tokens.is_empty(), "{repaired:?}");
    let last = next(&mut events).await.unwrap().unwrap();
    assert_eq!(text(&last), "b", "the repeated seq 1 is not passed on");
    assert!(last.finished);
    assert!(next(&mut events).await.is_none());
    serving.await.unwrap();
}

#[tokio::test]
async fn a_silent_connection_is_noticed_by_its_unanswered_pings() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let (mut ws, _) = server.open().await;
        send_json(&mut ws, r#"{"seq":1,"tokens":[]}"#).await;
        // Read everything and answer nothing, with the socket still open.
        let silent = tokio::spawn(async move { while let Some(Ok(_)) = ws.next().await {} });

        let reply = r#"{"type":"reconnected","reconnect_token":"token-2","last_request":0}"#;
        let mut ws = take_over(&server, "token-1", 1, reply).await;
        send_json(&mut ws, r#"{"seq":2,"tokens":[],"finished":true}"#).await;
        silent.abort();
    });

    let config = config().with_idle_timeout_ms(Some(3_000));
    let (_sink, mut events) = client.connect_stt(&config).await.unwrap().split();
    assert!(!next(&mut events).await.unwrap().unwrap().reconnected);
    assert!(next(&mut events).await.unwrap().unwrap().reconnected);
    assert!(next(&mut events).await.unwrap().unwrap().finished);
    serving.await.unwrap();
}

#[tokio::test]
async fn a_stream_a_newer_connection_holds_ends_the_events() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let (ws, _) = server.open().await;
        drop(ws);
        let reply =
            r#"{"error_code":409,"error_type":"connection_replaced","error_message":"replaced"}"#;
        take_over(&server, "token-1", 0, reply).await
    });

    let (_sink, mut events) = client.connect_stt(&config()).await.unwrap().split();
    let error = next(&mut events).await.unwrap().expect_err("the stream is held elsewhere");
    assert_eq!(error.api().unwrap().error_type.as_deref(), Some("connection_replaced"));
    assert!(next(&mut events).await.is_none());
    drop(serving.await.unwrap());
}

#[tokio::test]
async fn a_refused_takeover_surfaces_the_server_s_error() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let (ws, _) = server.open().await;
        drop(ws);
        take_over(&server, "token-1", 0, r#"{"error_code":400,"error_message":"Cannot continue"}"#)
            .await
    });

    let (mut sink, mut events) = client.connect_stt(&config()).await.unwrap().split();
    let error = next(&mut events).await.unwrap().expect_err("the takeover is refused");
    assert_eq!(error.api().unwrap().message, "Cannot continue");
    assert!(next(&mut events).await.is_none());
    // A caller that writes before it reads still learns why.
    let error = sink.send_audio(vec![1]).await.expect_err("the stream is over");
    assert_eq!(error.api().unwrap().message, "Cannot continue");
    drop(serving.await.unwrap());
}

/// Before the token there is nothing to continue, so a drop ends the events
/// as it does without reconnect: with the socket's error, which a caller can
/// retry with a fresh session.
#[tokio::test]
async fn a_drop_before_the_token_ends_the_events() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let mut ws = server.accept().await;
        recv_text(&mut ws).await;
    });

    let (_sink, mut events) = client.connect_stt(&config()).await.unwrap().split();
    let error = next(&mut events).await.unwrap().expect_err("the connection was reset");
    assert!(error.is_retryable(), "{error:?}");
    assert!(next(&mut events).await.is_none());
    serving.await.unwrap();
}

/// The 1000 close is what ends a resumable stream on the server; without it
/// the stream waits out its idle timeout, billed.
#[tokio::test]
async fn dropping_the_session_ends_the_audio_once_and_closes_with_1000() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let (mut ws, _) = server.open().await;
        let mut frames = Vec::new();
        while let Some(frame) = next_frame(&mut ws).await {
            let closed = frame.is_close();
            frames.push(frame);
            if closed {
                break;
            }
        }
        frames
    });

    let (mut sink, events) = client.connect_stt(&config()).await.unwrap().split();
    sink.send_audio(vec![1]).await.unwrap();
    sink.finish().await.unwrap();
    sink.finish().await.unwrap();
    drop((sink, events));

    let frames = serving.await.unwrap();
    assert_eq!(frames.len(), 3, "{frames:?}");
    assert_eq!(frames[0], Message::Binary(vec![1].into()));
    assert_eq!(frames[1], Message::Text("".into()), "one end of audio");
    match &frames[2] {
        Message::Close(Some(frame)) => assert_eq!(frame.code, CloseCode::Normal),
        other => panic!("expected the 1000 close, got {other:?}"),
    }
}

/// A server that ends the stream says why and closes. Both halves report
/// that reason, so a caller that writes before it reads learns it too.
#[tokio::test]
async fn both_halves_report_why_the_server_ended_the_stream() {
    let server = Server::start().await;
    let client = Client::new("sk-test").with_stt_url(url::Url::parse(&server.url).unwrap());
    let serving = tokio::spawn(async move {
        let (mut ws, _) = server.open().await;
        next_frame(&mut ws).await;
        send_json(&mut ws, r#"{"error_code":503,"error_message":"the service is unavailable"}"#)
            .await;
    });

    let (mut sink, mut events) = client.connect_stt(&config()).await.unwrap().split();
    let writing = tokio::spawn(async move {
        loop {
            if let Err(error) = sink.send_audio(vec![0; 640]).await {
                return error;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    let error = next(&mut events).await.unwrap().expect_err("the server ended the stream");
    assert_eq!(error.api().map(|e| e.code), Some(503), "{error:?}");
    let error = tokio::time::timeout(WAIT, writing).await.unwrap().unwrap();
    assert_eq!(error.api().map(|e| e.code), Some(503), "{error:?}");
    serving.await.unwrap();
}
