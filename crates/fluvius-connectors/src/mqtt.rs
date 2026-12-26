//! MQTT connector, publish/subscribe events via MQTT (rumqttc).

use std::collections::VecDeque;
use std::time::Duration;

use fluvius_core::event::{Event, OutputEvent};
use rumqttc::{
    AsyncClient, ConnectReturnCode, ConnectionError, Event as MqttEvent, EventLoop, MqttOptions,
    Outgoing, Packet, Publish, QoS, SubscribeReasonCode,
};
use tokio::sync::{mpsc, watch};

use crate::websocket::{RECONNECT_BACKOFF_FACTOR, RECONNECT_FIRST_DELAY, RECONNECT_MAX_DELAY};

/// MQTT connection configuration.
#[derive(Debug, Clone)]
pub struct MqttConfig {
    pub broker_url: String,
    pub topic: String,
    pub client_id: String,
    pub qos: MqttQos,
    pub keep_alive: Duration,
    pub username: Option<String>,
    pub password: Option<String>,
}

/// MQTT Quality of Service levels.
#[derive(Debug, Clone, Copy)]
pub enum MqttQos {
    /// At most once (fire and forget).
    AtMostOnce,
    /// At least once (acknowledged delivery).
    AtLeastOnce,
    /// Exactly once (assured delivery).
    ExactlyOnce,
}

impl From<MqttQos> for QoS {
    fn from(q: MqttQos) -> Self {
        match q {
            MqttQos::AtMostOnce => QoS::AtMostOnce,
            MqttQos::AtLeastOnce => QoS::AtLeastOnce,
            MqttQos::ExactlyOnce => QoS::ExactlyOnce,
        }
    }
}

impl MqttConfig {
    pub fn new(broker_url: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            broker_url: broker_url.into(),
            topic: topic.into(),
            client_id: "fluvius-mqtt".to_string(),
            qos: MqttQos::AtLeastOnce,
            keep_alive: Duration::from_secs(30),
            username: None,
            password: None,
        }
    }

    pub fn with_credentials(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    pub fn with_qos(mut self, qos: MqttQos) -> Self {
        self.qos = qos;
        self
    }

    /// Reject configs that cannot connect.
    pub fn validate(&self) -> Result<(), MqttError> {
        self.host_port()?;
        if self.topic.trim().is_empty() {
            return Err(MqttError::Config("topic must not be empty".into()));
        }
        Ok(())
    }

    /// Parse `mqtt://host:port`, `tcp://host:port`, or `host:port`.
    fn host_port(&self) -> Result<(String, u16), MqttError> {
        let raw = self
            .broker_url
            .strip_prefix("mqtt://")
            .or_else(|| self.broker_url.strip_prefix("tcp://"))
            .unwrap_or(&self.broker_url);
        let (host, port) = raw
            .split_once(':')
            .ok_or_else(|| MqttError::Config(format!("invalid broker url: {}", self.broker_url)))?;
        if host.is_empty() {
            return Err(MqttError::Config(format!(
                "invalid broker url: {}",
                self.broker_url
            )));
        }
        let port: u16 = port.parse().map_err(|_| {
            MqttError::Config(format!("invalid port in broker url: {}", self.broker_url))
        })?;
        Ok((host.to_string(), port))
    }

    fn options(&self) -> Result<MqttOptions, MqttError> {
        let (host, port) = self.host_port()?;
        let mut opts = MqttOptions::new(&self.client_id, host, port);
        opts.set_keep_alive(self.keep_alive);
        if let (Some(user), Some(pass)) = (&self.username, &self.password) {
            opts.set_credentials(user, pass);
        }
        Ok(opts)
    }
}

/// Serialize an output event to a JSON payload.
fn encode_output(event: &OutputEvent) -> Result<Vec<u8>, MqttError> {
    serde_json::to_vec(event).map_err(|e| MqttError::Serialization(e.to_string()))
}

/// Deserialize a JSON payload into an input event.
fn decode_event(bytes: &[u8]) -> Result<Event, MqttError> {
    serde_json::from_slice(bytes).map_err(|e| MqttError::Serialization(e.to_string()))
}

async fn wait_to_reconnect(
    broker_url: &str,
    error: ConnectionError,
    delay: &mut Duration,
) -> Result<(), MqttError> {
    if let ConnectionError::ConnectionRefused(code) = error
        && code != ConnectReturnCode::ServiceUnavailable
    {
        return Err(MqttError::Connection(format!(
            "{broker_url} refused the connection: {code:?}"
        )));
    }
    eprintln!("mqtt broker {broker_url} unreachable: {error}");
    tokio::time::sleep(*delay).await;
    *delay = (*delay * RECONNECT_BACKOFF_FACTOR).min(RECONNECT_MAX_DELAY);
    Ok(())
}

pub struct Subscription {
    config: MqttConfig,
    client: AsyncClient,
    eventloop: EventLoop,
    delay: Duration,
}

impl Subscription {
    pub fn new(config: MqttConfig) -> Result<Self, MqttError> {
        config.validate()?;
        let (client, eventloop) = AsyncClient::new(config.options()?, 100);
        Ok(Self {
            config,
            client,
            eventloop,
            delay: RECONNECT_FIRST_DELAY,
        })
    }

    pub async fn next_message(&mut self) -> Result<Publish, MqttError> {
        loop {
            match self.eventloop.poll().await {
                Ok(MqttEvent::Incoming(Packet::ConnAck(_))) => {
                    self.delay = RECONNECT_FIRST_DELAY;
                    // brokers drop the subscriptions of a clean session on disconnect
                    self.client
                        .subscribe(&self.config.topic, self.config.qos.into())
                        .await
                        .map_err(|e| MqttError::Connection(e.to_string()))?;
                }
                Ok(MqttEvent::Incoming(Packet::SubAck(answer)))
                    if answer.return_codes.contains(&SubscribeReasonCode::Failure) =>
                {
                    return Err(MqttError::Connection(format!(
                        "{} refused the subscription to {}",
                        self.config.broker_url, self.config.topic
                    )));
                }
                Ok(MqttEvent::Incoming(Packet::Publish(publish))) => return Ok(publish),
                Ok(_) => {}
                Err(e) => wait_to_reconnect(&self.config.broker_url, e, &mut self.delay).await?,
            }
        }
    }
}

/// MQTT subscriber source, reads events from an MQTT topic.
pub struct MqttSource {
    config: MqttConfig,
}

impl MqttSource {
    pub fn new(config: MqttConfig) -> Self {
        Self { config }
    }

    /// Subscribe and forward decoded events until the receiver is dropped. A lost
    /// connection is retried, a connection the broker refuses fails.
    pub async fn start(&self, sender: mpsc::Sender<Event>) -> Result<(), MqttError> {
        let mut subscription = Subscription::new(self.config.clone())?;
        loop {
            let message = subscription.next_message().await?;
            match decode_event(&message.payload) {
                Ok(event) => {
                    if sender.send(event).await.is_err() {
                        break;
                    }
                }
                Err(e) => eprintln!("Warning: skipping malformed mqtt message: {e}"),
            }
        }
        Ok(())
    }

    pub fn config(&self) -> &MqttConfig {
        &self.config
    }
}

/// MQTT publisher sink, publishes output events to an MQTT topic.
pub struct MqttSink {
    config: MqttConfig,
    client: AsyncClient,
    eventloop: EventLoop,
}

impl MqttSink {
    pub fn new(config: MqttConfig) -> Result<Self, MqttError> {
        config.validate()?;
        let (client, eventloop) = AsyncClient::new(config.options()?, 100);
        Ok(Self {
            config,
            client,
            eventloop,
        })
    }

    /// Publish outputs until the channel closes and the broker has every one of them. A
    /// lost connection is retried, a connection the broker refuses fails.
    pub async fn run(self, mut outputs: mpsc::Receiver<OutputEvent>) -> Result<(), MqttError> {
        let Self {
            config,
            client,
            eventloop,
        } = self;
        let qos = QoS::from(config.qos);
        let (delivered_sender, mut delivered) = watch::channel(0_u64);

        let publish_all = async {
            let mut published = 0;
            while let Some(event) = outputs.recv().await {
                client
                    .publish(&config.topic, qos, false, encode_output(&event)?)
                    .await
                    .map_err(|e| MqttError::Publish(e.to_string()))?;
                published += 1;
            }
            delivered
                .wait_for(|count| *count >= published)
                .await
                .map_err(|e| MqttError::Publish(e.to_string()))?;
            Ok::<(), MqttError>(())
        };

        tokio::select! {
            result = publish_all => result,
            error = deliver(&config.broker_url, eventloop, qos, delivered_sender) => Err(error),
        }
    }

    pub fn config(&self) -> &MqttConfig {
        &self.config
    }
}

async fn deliver(
    broker_url: &str,
    mut eventloop: EventLoop,
    qos: QoS,
    delivered: watch::Sender<u64>,
) -> MqttError {
    let mut unsent = VecDeque::new();
    let mut delay = RECONNECT_FIRST_DELAY;
    loop {
        match eventloop.poll().await {
            Ok(MqttEvent::Incoming(Packet::ConnAck(_))) => {
                delay = RECONNECT_FIRST_DELAY;
                eventloop.pending.append(&mut unsent);
            }
            Ok(event) if is_delivery(&event, qos) => delivered.send_modify(|count| *count += 1),
            Ok(_) => {}
            Err(e) => {
                // rumqttc clears its pending publishes when the broker starts a new session
                unsent.append(&mut eventloop.pending);
                if let Err(refused) = wait_to_reconnect(broker_url, e, &mut delay).await {
                    return refused;
                }
            }
        }
    }
}

fn is_delivery(event: &MqttEvent, qos: QoS) -> bool {
    matches!(
        (qos, event),
        (QoS::AtMostOnce, MqttEvent::Outgoing(Outgoing::Publish(_)))
            | (QoS::AtLeastOnce, MqttEvent::Incoming(Packet::PubAck(_)))
            | (QoS::ExactlyOnce, MqttEvent::Incoming(Packet::PubComp(_)))
    )
}

/// MQTT-related errors.
#[derive(Debug, thiserror::Error)]
pub enum MqttError {
    #[error("MQTT config error: {0}")]
    Config(String),
    #[error("MQTT connection error: {0}")]
    Connection(String),
    #[error("MQTT publish error: {0}")]
    Publish(String),
    #[error("Serialization error: {0}")]
    Serialization(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[test]
    fn test_mqtt_config() {
        let config = MqttConfig::new("mqtt://localhost:1883", "sensors/gps")
            .with_credentials("user", "pass")
            .with_qos(MqttQos::ExactlyOnce);
        assert_eq!(config.topic, "sensors/gps");
        assert!(config.username.is_some());
    }

    #[test]
    fn test_mqtt_config_validate() {
        assert!(
            MqttConfig::new("mqtt://localhost:1883", "t")
                .validate()
                .is_ok()
        );
        assert!(
            MqttConfig::new("tcp://localhost:1883", "t")
                .validate()
                .is_ok()
        );
        assert!(MqttConfig::new("localhost:1883", "t").validate().is_ok());
        assert!(MqttConfig::new("localhost", "t").validate().is_err());
        assert!(
            MqttConfig::new("mqtt://localhost:notaport", "t")
                .validate()
                .is_err()
        );
        assert!(
            MqttConfig::new("mqtt://localhost:1883", "")
                .validate()
                .is_err()
        );
    }

    #[test]
    fn test_host_port_parse() {
        let (host, port) = MqttConfig::new("mqtt://broker.local:1884", "t")
            .host_port()
            .unwrap();
        assert_eq!(host, "broker.local");
        assert_eq!(port, 1884);
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let event = Event::now("drone-1", 5.0, 6.0).with_heading(90.0);
        let output = OutputEvent {
            source_event: event.clone(),
            operator: "proximity".into(),
            payload: serde_json::json!({"count": 3}),
        };
        let bytes = encode_output(&output).unwrap();
        let decoded: OutputEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.operator, "proximity");

        let event_bytes = serde_json::to_vec(&event).unwrap();
        let decoded_event = decode_event(&event_bytes).unwrap();
        assert_eq!(decoded_event.entity_id, "drone-1");
        assert_eq!(decoded_event.heading, Some(90.0));
    }

    #[test]
    fn test_decode_rejects_garbage() {
        assert!(decode_event(b"{bad").is_err());
    }

    const CONNECT: u8 = 1;
    const PUBLISH: u8 = 3;
    const SUBSCRIBE: u8 = 8;
    const ACCEPTED: u8 = 0;
    const NOT_AUTHORIZED: u8 = 5;

    async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let packet_type = stream.read_u8().await.unwrap() >> 4;
        let mut length = 0;
        let mut shift = 0;
        loop {
            let byte = stream.read_u8().await.unwrap();
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        (packet_type, body)
    }

    async fn accept_client(listener: &TcpListener, return_code: u8) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(read_packet(&mut stream).await.0, CONNECT);
        stream.write_all(&[0x20, 2, 0, return_code]).await.unwrap();
        stream
    }

    async fn broker() -> (TcpListener, MqttConfig) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let config = MqttConfig::new(format!("mqtt://{address}"), "gps");
        (listener, config)
    }

    async fn send_event_to_subscriber(listener: &TcpListener, entity: &str) -> TcpStream {
        let mut stream = accept_client(listener, ACCEPTED).await;
        let (packet_type, body) = read_packet(&mut stream).await;
        assert_eq!(packet_type, SUBSCRIBE);
        stream
            .write_all(&[0x90, 3, body[0], body[1], 1])
            .await
            .unwrap();

        let mut publish = b"\x00\x03gps".to_vec();
        publish.extend(serde_json::to_vec(&Event::now(entity, 1.0, 2.0)).unwrap());
        let length = publish.len();
        let header = [0x30, (length & 0x7f) as u8 | 0x80, (length >> 7) as u8];
        stream.write_all(&header).await.unwrap();
        stream.write_all(&publish).await.unwrap();
        stream
    }

    #[tokio::test]
    async fn source_resubscribes_after_the_broker_restarts() {
        let (listener, config) = broker().await;
        let broker = tokio::spawn(async move {
            drop(send_event_to_subscriber(&listener, "before").await);
            send_event_to_subscriber(&listener, "after").await
        });

        let (sender, mut events) = mpsc::channel(10);
        let reading = tokio::spawn(async move { MqttSource::new(config).start(sender).await });
        assert_eq!(events.recv().await.unwrap().entity_id, "before");
        assert_eq!(events.recv().await.unwrap().entity_id, "after");

        let _stream = broker.await.unwrap();
        reading.abort();
    }

    #[tokio::test]
    async fn source_fails_when_the_broker_refuses_it() {
        let (listener, config) = broker().await;
        tokio::spawn(async move { accept_client(&listener, NOT_AUTHORIZED).await });

        let (sender, _events) = mpsc::channel(10);
        let error = MqttSource::new(config).start(sender).await.unwrap_err();
        assert!(error.to_string().contains("NotAuthorized"), "{error}");
    }

    #[tokio::test]
    async fn source_fails_when_the_broker_refuses_the_subscription() {
        let (listener, config) = broker().await;
        tokio::spawn(async move {
            let mut stream = accept_client(&listener, ACCEPTED).await;
            let (_, body) = read_packet(&mut stream).await;
            stream
                .write_all(&[0x90, 3, body[0], body[1], 0x80])
                .await
                .unwrap();
            // rumqttc reports a closed connection before the packets it read from it
            std::future::pending::<()>().await;
        });

        let (sender, _events) = mpsc::channel(10);
        let error = MqttSource::new(config).start(sender).await.unwrap_err();
        assert!(error.to_string().contains("subscription"), "{error}");
    }

    #[tokio::test]
    async fn sink_delivers_every_output_before_it_returns_across_a_broker_restart() {
        let (listener, config) = broker().await;
        let broker = tokio::spawn(async move {
            let mut lost = accept_client(&listener, ACCEPTED).await;
            assert_eq!(read_packet(&mut lost).await.0, PUBLISH);
            drop(lost);

            let mut stream = accept_client(&listener, ACCEPTED).await;
            let mut entities = Vec::new();
            for _ in 0..3 {
                let (packet_type, body) = read_packet(&mut stream).await;
                assert_eq!(packet_type, PUBLISH);
                // the topic is five bytes with its length, then the packet id
                let output: OutputEvent = serde_json::from_slice(&body[7..]).unwrap();
                entities.push(output.source_event.entity_id);
                stream
                    .write_all(&[0x40, 2, body[5], body[6]])
                    .await
                    .unwrap();
            }
            (entities, stream)
        });

        let (sender, outputs) = mpsc::channel(10);
        for entity in ["v1", "v2", "v3"] {
            let output = OutputEvent {
                source_event: Event::now(entity, 1.0, 2.0),
                operator: "proximity".into(),
                payload: serde_json::json!({}),
            };
            sender.send(output).await.unwrap();
        }
        drop(sender);
        MqttSink::new(config).unwrap().run(outputs).await.unwrap();

        let (entities, _stream) = broker.await.unwrap();
        assert_eq!(entities, vec!["v1", "v2", "v3"]);
    }

    /// Round-trip through a real mosquitto broker. Needs docker; run with:
    /// `cargo test -p fluvius-connectors --features mqtt -- --ignored mqtt_broker`
    #[tokio::test]
    #[ignore]
    async fn mqtt_broker_roundtrip() {
        use std::process::Command;

        let name = "fluvius-mqtt-test";
        let _ = Command::new("docker").args(["rm", "-f", name]).output();
        let run = Command::new("docker")
            .args([
                "run",
                "--rm",
                "-d",
                "--name",
                name,
                "-p",
                "18831:1883",
                "eclipse-mosquitto:2",
                "mosquitto",
                "-c",
                "/mosquitto-no-auth.conf",
            ])
            .output()
            .expect("docker run");
        assert!(run.status.success(), "docker run failed: {run:?}");
        tokio::time::sleep(Duration::from_secs(2)).await;

        let config = MqttConfig::new("mqtt://127.0.0.1:18831", "fluvius/events");
        let source = MqttSource::new(config.clone());
        let (tx, mut rx) = mpsc::channel(16);
        let consume = tokio::spawn(async move { source.start(tx).await });

        // let the subscriber connect before publishing
        tokio::time::sleep(Duration::from_secs(1)).await;

        // publish an Event-shaped payload via a separate client
        let mut pub_cfg = MqttConfig::new("mqtt://127.0.0.1:18831", "fluvius/events");
        pub_cfg.client_id = "fluvius-mqtt-pub".into();
        let (pub_client, mut pub_loop) = AsyncClient::new(pub_cfg.options().unwrap(), 10);
        tokio::spawn(async move { while pub_loop.poll().await.is_ok() {} });
        let event = Event::now("boat-3", 10.0, 20.0);
        pub_client
            .publish(
                "fluvius/events",
                QoS::AtLeastOnce,
                false,
                serde_json::to_vec(&event).unwrap(),
            )
            .await
            .unwrap();

        let received = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("timed out waiting for event")
            .expect("channel closed");
        assert_eq!(received.entity_id, "boat-3");

        consume.abort();
        let _ = Command::new("docker").args(["rm", "-f", name]).output();
    }
}
