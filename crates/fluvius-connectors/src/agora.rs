use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio_tungstenite::tungstenite::http::{StatusCode, Uri};
use tokio_tungstenite::tungstenite::{ClientRequestBuilder, Error as TungsteniteError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::websocket::{RECONNECT_BACKOFF_FACTOR, RECONNECT_FIRST_DELAY, RECONNECT_MAX_DELAY};

// agora takes 200 readings a second from one feed, which four frames of 50 never exceed
const READINGS_PER_FRAME: usize = 50;
const PAUSE_AFTER_FRAME: Duration = Duration::from_millis(250);
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_IDENTIFIER_BYTES: usize = 128;
const RETRIED_REFUSALS: [&str; 2] = ["rate limit exceeded", "database error"];

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Reading {
    pub asset: String,
    pub kind: String,
    pub value: f64,
    pub at: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum FeedReply {
    Ack,
    Error { reason: String },
}

#[derive(Debug, thiserror::Error)]
pub enum AgoraError {
    #[error("agora refused the feed: {0}")]
    Refused(String),
    #[error("agora unreachable: {0}")]
    Unreachable(String),
}

impl From<TungsteniteError> for AgoraError {
    fn from(error: TungsteniteError) -> Self {
        match error {
            TungsteniteError::Http(response) if response.status() == StatusCode::UNAUTHORIZED => {
                Self::Refused("the feed token is invalid or revoked".into())
            }
            TungsteniteError::Http(response) if response.status().is_client_error() => {
                Self::Refused(format!("the url answered {}", response.status()))
            }
            TungsteniteError::Url(error) => Self::Refused(error.to_string()),
            error => Self::Unreachable(error.to_string()),
        }
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub fn is_valid_identifier(text: &str) -> bool {
    // agora closes the socket on an identifier outside these rules
    !text.is_empty()
        && text.len() <= MAX_IDENTIFIER_BYTES
        && !text
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
}

fn report_dropped(count: u64) {
    eprintln!("{count} readings dropped, they arrive faster than agora takes them");
}

async fn next_frame(readings: &mut broadcast::Receiver<Reading>) -> Option<Vec<Reading>> {
    let mut frame = Vec::new();
    while frame.is_empty() {
        match readings.recv().await {
            Ok(reading) => frame.push(reading),
            Err(RecvError::Lagged(count)) => report_dropped(count),
            Err(RecvError::Closed) => return None,
        }
    }
    while frame.len() < READINGS_PER_FRAME {
        match readings.try_recv() {
            Ok(reading) => frame.push(reading),
            Err(TryRecvError::Lagged(count)) => report_dropped(count),
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }
    Some(frame)
}

async fn deliver(
    url: &Uri,
    token: &str,
    socket: &mut Option<Socket>,
    frame: &str,
) -> Result<(), AgoraError> {
    let connection = match socket {
        Some(connection) => connection,
        None => {
            let request = ClientRequestBuilder::new(url.clone())
                .with_sub_protocol("bearer")
                .with_sub_protocol(token);
            socket.insert(connect_async(request).await?.0)
        }
    };
    connection.send(Message::text(frame)).await?;
    while let Some(message) = connection.next().await {
        let Message::Text(text) = message? else {
            continue;
        };
        let reply = serde_json::from_str(&text)
            .map_err(|error| AgoraError::Refused(format!("unknown reply {text}: {error}")))?;
        return match reply {
            FeedReply::Ack => Ok(()),
            FeedReply::Error { reason } if RETRIED_REFUSALS.contains(&reason.as_str()) => {
                Err(AgoraError::Unreachable(reason))
            }
            FeedReply::Error { reason } => Err(AgoraError::Refused(reason)),
        };
    }
    Err(AgoraError::Unreachable("the connection closed".into()))
}

pub async fn send_readings(
    url: &str,
    token: &str,
    mut readings: broadcast::Receiver<Reading>,
) -> Result<(), AgoraError> {
    let url: Uri = url
        .parse()
        .map_err(|error| AgoraError::Refused(format!("{url} is not a url: {error}")))?;
    let mut socket = None;
    let mut delay = RECONNECT_FIRST_DELAY;

    while let Some(frame) = next_frame(&mut readings).await {
        let frame = json!({"type": "readings", "readings": frame}).to_string();
        loop {
            let delivery = deliver(&url, token, &mut socket, &frame);
            let error = match tokio::time::timeout(REPLY_TIMEOUT, delivery).await {
                Ok(Ok(())) => break,
                Ok(Err(refused @ AgoraError::Refused(_))) => return Err(refused),
                Ok(Err(unreachable)) => unreachable,
                Err(_) => AgoraError::Unreachable("no answer".into()),
            };
            eprintln!("{error}, sending again");
            socket = None;
            tokio::time::sleep(delay).await;
            delay = (delay * RECONNECT_BACKOFF_FACTOR).min(RECONNECT_MAX_DELAY);
        }
        delay = RECONNECT_FIRST_DELAY;
        tokio::time::sleep(PAUSE_AFTER_FRAME).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::{
        Callback, ErrorResponse, Request, Response,
    };

    const PROTOCOL_HEADER: &str = "sec-websocket-protocol";

    fn reading(asset: &str) -> Reading {
        Reading {
            asset: asset.into(),
            kind: "temperature".into(),
            value: 21.5,
            at: "2026-12-26T12:00:00Z".into(),
        }
    }

    struct FeedHandshake;

    impl Callback for FeedHandshake {
        fn on_request(
            self,
            request: &Request,
            mut response: Response,
        ) -> Result<Response, ErrorResponse> {
            assert_eq!(request.headers()[PROTOCOL_HEADER], "bearer, feed-token");
            response
                .headers_mut()
                .insert(PROTOCOL_HEADER, "bearer".parse().unwrap());
            Ok(response)
        }
    }

    async fn accept_feed(listener: &TcpListener) -> WebSocketStream<TcpStream> {
        let (stream, _) = listener.accept().await.unwrap();
        accept_hdr_async(stream, FeedHandshake).await.unwrap()
    }

    async fn next_message(socket: &mut WebSocketStream<TcpStream>) -> Value {
        let message = socket.next().await.unwrap().unwrap();
        serde_json::from_str(message.to_text().unwrap()).unwrap()
    }

    async fn reply(socket: &mut WebSocketStream<TcpStream>, body: Value) {
        socket.send(Message::text(body.to_string())).await.unwrap();
    }

    async fn feed(readings: &[Reading]) -> (TcpListener, JoinHandle<Result<(), AgoraError>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/feeds/ws", listener.local_addr().unwrap());
        let (sender, receiver) = broadcast::channel(1024);
        for reading in readings {
            sender.send(reading.clone()).unwrap();
        }
        let sending =
            tokio::spawn(async move { send_readings(&url, "feed-token", receiver).await });
        (listener, sending)
    }

    #[tokio::test]
    async fn a_frame_without_an_answer_is_sent_again_after_a_reconnect() {
        let (listener, sending) = feed(&[reading("pump-1"), reading("pump-2")]).await;

        let mut lost = accept_feed(&listener).await;
        let first = next_message(&mut lost).await;
        drop(lost);

        let mut socket = accept_feed(&listener).await;
        assert_eq!(next_message(&mut socket).await, first);
        assert_eq!(
            first,
            json!({"type": "readings", "readings": [reading("pump-1"), reading("pump-2")]})
        );
        reply(&mut socket, json!({"type": "ack", "count": 2})).await;
        sending.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_frame_over_the_rate_limit_is_sent_again() {
        let (listener, sending) = feed(&[reading("pump-1")]).await;

        let mut limited = accept_feed(&listener).await;
        let first = next_message(&mut limited).await;
        reply(
            &mut limited,
            json!({"type": "error", "reason": "rate limit exceeded"}),
        )
        .await;

        let mut socket = accept_feed(&listener).await;
        assert_eq!(next_message(&mut socket).await, first);
        reply(&mut socket, json!({"type": "ack", "count": 1})).await;
        sending.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_full_frame_has_fifty_readings() {
        let readings: Vec<Reading> = (0..60).map(|i| reading(&format!("pump-{i}"))).collect();
        let (listener, sending) = feed(&readings).await;

        let mut socket = accept_feed(&listener).await;
        for count in [50, 10] {
            let frame = next_message(&mut socket).await;
            assert_eq!(frame["readings"].as_array().unwrap().len(), count);
            reply(&mut socket, json!({"type": "ack", "count": count})).await;
        }
        sending.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_revoked_feed_fails() {
        let (listener, sending) = feed(&[reading("pump-1")]).await;

        let mut socket = accept_feed(&listener).await;
        next_message(&mut socket).await;
        reply(
            &mut socket,
            json!({"type": "error", "reason": "feed revoked"}),
        )
        .await;
        let error = sending.await.unwrap().unwrap_err();
        assert!(matches!(error, AgoraError::Refused(reason) if reason == "feed revoked"));
    }

    #[tokio::test]
    async fn an_invalid_token_fails() {
        let (listener, sending) = feed(&[reading("pump-1")]).await;

        let (mut stream, _) = listener.accept().await.unwrap();
        stream
            .write_all(b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n")
            .await
            .unwrap();
        let error = sending.await.unwrap().unwrap_err();
        assert!(matches!(error, AgoraError::Refused(reason) if reason.contains("token")));
    }
}
