//! Kafka connector, produce/consume events via Apache Kafka (rdkafka).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use fluvius_core::event::{Event, KafkaOffset, OutputEvent};
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::KafkaResult;
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::RDKafkaRespErr;
use rdkafka::util::Timeout;
use tokio::sync::{mpsc, watch};

/// Kafka connection configuration.
#[derive(Debug, Clone)]
pub struct KafkaConfig {
    pub brokers: Vec<String>,
    pub topic: String,
    pub group_id: Option<String>,
    pub client_id: String,
    /// Consumer poll interval.
    pub poll_interval: Duration,
}

impl KafkaConfig {
    pub fn new(brokers: Vec<String>, topic: impl Into<String>) -> Self {
        Self {
            brokers,
            topic: topic.into(),
            group_id: None,
            client_id: "fluvius".to_string(),
            poll_interval: Duration::from_millis(100),
        }
    }

    pub fn with_group(mut self, group: impl Into<String>) -> Self {
        self.group_id = Some(group.into());
        self
    }

    /// Reject configs that cannot connect.
    pub fn validate(&self) -> Result<(), KafkaError> {
        if self.brokers.is_empty() || self.brokers.iter().any(|b| b.trim().is_empty()) {
            return Err(KafkaError::Config("at least one broker is required".into()));
        }
        if self.topic.trim().is_empty() {
            return Err(KafkaError::Config("topic must not be empty".into()));
        }
        Ok(())
    }

    fn bootstrap_servers(&self) -> String {
        self.brokers.join(",")
    }
}

/// Serialize an output event to a JSON payload.
fn encode_output(event: &OutputEvent) -> Result<Vec<u8>, KafkaError> {
    serde_json::to_vec(event).map_err(|e| KafkaError::Serialization(e.to_string()))
}

/// Deserialize a JSON payload into an input event.
fn decode_event(bytes: &[u8]) -> Result<Event, KafkaError> {
    serde_json::from_slice(bytes).map_err(|e| KafkaError::Serialization(e.to_string()))
}

struct ResumeContext {
    topic: String,
    start_offset_by_partition: Mutex<BTreeMap<i32, i64>>,
}

impl ResumeContext {
    fn set_start_offsets(&self, assigned: &mut TopicPartitionList) -> KafkaResult<()> {
        let mut start_offset_by_partition = self
            .start_offset_by_partition
            .lock()
            .expect("kafka start offsets poisoned");
        let partitions: Vec<i32> = assigned.elements().iter().map(|e| e.partition()).collect();
        for partition in partitions {
            if let Some(offset) = start_offset_by_partition.remove(&partition) {
                assigned.set_partition_offset(&self.topic, partition, Offset::Offset(offset))?;
            }
        }
        Ok(())
    }
}

impl ClientContext for ResumeContext {}

impl ConsumerContext for ResumeContext {
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        event: RDKafkaRespErr,
        partitions: &mut TopicPartitionList,
    ) {
        let outcome = match event {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => self
                .set_start_offsets(partitions)
                .and_then(|()| consumer.assign(partitions)),
            _ => consumer.unassign(),
        };
        if let Err(e) = outcome {
            eprintln!("kafka partition assignment failed: {e}");
        }
    }
}

fn store_offsets(
    consumer: &StreamConsumer<ResumeContext>,
    topic: &str,
    next_offset_by_partition: &BTreeMap<i32, i64>,
) -> KafkaResult<()> {
    let mut offsets = TopicPartitionList::new();
    // librdkafka refuses to store an offset for a partition that moved to another consumer
    for assigned in consumer.assignment()?.elements_for_topic(topic) {
        if let Some(next_offset) = next_offset_by_partition.get(&assigned.partition()) {
            offsets.add_partition_offset(
                topic,
                assigned.partition(),
                Offset::Offset(*next_offset),
            )?;
        }
    }
    consumer.store_offsets(&offsets)
}

/// Kafka consumer source, reads events from a Kafka topic.
pub struct KafkaSource {
    config: KafkaConfig,
}

impl KafkaSource {
    pub fn new(config: KafkaConfig) -> Self {
        Self { config }
    }

    /// Consume events into the given channel until the receiver is dropped. Partitions
    /// with an offset in `committable` start there, and only offsets put there are
    /// committed to the group.
    pub async fn start(
        &self,
        sender: mpsc::Sender<Event>,
        mut committable: watch::Receiver<BTreeMap<i32, i64>>,
    ) -> Result<(), KafkaError> {
        self.config.validate()?;
        let context = ResumeContext {
            topic: self.config.topic.clone(),
            start_offset_by_partition: Mutex::new(committable.borrow_and_update().clone()),
        };
        let consumer: StreamConsumer<ResumeContext> = ClientConfig::new()
            .set("bootstrap.servers", self.config.bootstrap_servers())
            .set(
                "group.id",
                self.config
                    .group_id
                    .clone()
                    .unwrap_or_else(|| "fluvius".to_string()),
            )
            .set("client.id", &self.config.client_id)
            .set("enable.auto.commit", "true")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .create_with_context(context)
            .map_err(|e| KafkaError::Connection(e.to_string()))?;

        consumer
            .subscribe(&[&self.config.topic])
            .map_err(|e| KafkaError::Connection(e.to_string()))?;

        loop {
            let received = tokio::select! {
                received = consumer.recv() => received,
                changed = committable.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let next_offset_by_partition = committable.borrow_and_update().clone();
                    if let Err(e) =
                        store_offsets(&consumer, &self.config.topic, &next_offset_by_partition)
                    {
                        eprintln!("kafka offsets not stored, the next ones replace them: {e}");
                    }
                    continue;
                }
            };
            let msg = received.map_err(|e| KafkaError::Connection(e.to_string()))?;
            let Some(payload) = msg.payload() else {
                continue;
            };
            match decode_event(payload) {
                Ok(mut event) => {
                    event.kafka_offset = Some(KafkaOffset {
                        partition: msg.partition(),
                        offset: msg.offset(),
                    });
                    if sender.send(event).await.is_err() {
                        break;
                    }
                }
                Err(e) => eprintln!("Warning: skipping malformed kafka message: {e}"),
            }
        }
        Ok(())
    }

    pub fn config(&self) -> &KafkaConfig {
        &self.config
    }
}

/// Kafka producer sink, writes output events to a Kafka topic.
pub struct KafkaSink {
    config: KafkaConfig,
    producer: FutureProducer,
}

impl KafkaSink {
    /// Build a producer connected to the configured brokers.
    pub fn new(config: KafkaConfig) -> Result<Self, KafkaError> {
        config.validate()?;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", config.bootstrap_servers())
            .set("client.id", &config.client_id)
            .create()
            .map_err(|e| KafkaError::Connection(e.to_string()))?;
        Ok(Self { config, producer })
    }

    /// Publish an output event, keyed by source entity id.
    pub async fn send(&self, event: &OutputEvent) -> Result<(), KafkaError> {
        let payload = encode_output(event)?;
        let key = event.source_event.entity_id.clone();
        let record = FutureRecord::to(&self.config.topic)
            .payload(&payload)
            .key(&key);
        self.producer
            .send(record, Timeout::After(Duration::from_secs(5)))
            .await
            .map_err(|(e, _)| KafkaError::Connection(e.to_string()))?;
        Ok(())
    }

    pub fn config(&self) -> &KafkaConfig {
        &self.config
    }
}

/// Kafka-related errors.
#[derive(Debug, thiserror::Error)]
pub enum KafkaError {
    #[error("Kafka config error: {0}")]
    Config(String),
    #[error("Kafka connection error: {0}")]
    Connection(String),
    #[error("Serialization error: {0}")]
    Serialization(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::mocking::MockCluster;

    #[test]
    fn test_kafka_config() {
        let config = KafkaConfig::new(vec!["localhost:9092".to_string()], "events")
            .with_group("fluvius-group");
        assert_eq!(config.topic, "events");
        assert_eq!(config.group_id, Some("fluvius-group".to_string()));
    }

    #[test]
    fn test_kafka_config_validate() {
        assert!(
            KafkaConfig::new(vec!["localhost:9092".into()], "events")
                .validate()
                .is_ok()
        );
        assert!(KafkaConfig::new(vec![], "events").validate().is_err());
        assert!(
            KafkaConfig::new(vec!["localhost:9092".into()], "")
                .validate()
                .is_err()
        );
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let event = Event::now("v1", 1.0, 2.0).with_speed(9.5);
        let output = OutputEvent {
            source_event: event.clone(),
            operator: "geofence".into(),
            payload: serde_json::json!({"zone": "depot"}),
        };
        let bytes = encode_output(&output).unwrap();
        let decoded: OutputEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.operator, "geofence");
        assert_eq!(decoded.source_event.entity_id, "v1");

        let event_bytes = serde_json::to_vec(&event).unwrap();
        let decoded_event = decode_event(&event_bytes).unwrap();
        assert_eq!(decoded_event.entity_id, "v1");
        assert_eq!(decoded_event.speed, Some(9.5));
    }

    #[test]
    fn test_decode_rejects_garbage() {
        assert!(decode_event(b"not json").is_err());
    }

    const TOPIC: &str = "gps";

    async fn publish_events(config: &KafkaConfig, count: usize) {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", config.bootstrap_servers())
            .create()
            .unwrap();
        for i in 0..count {
            let payload = serde_json::to_vec(&Event::now(format!("v{i}"), 0.0, 0.0)).unwrap();
            producer
                .send(
                    FutureRecord::<(), _>::to(TOPIC).payload(&payload),
                    Timeout::After(Duration::from_secs(30)),
                )
                .await
                .unwrap();
        }
    }

    async fn read_offsets(
        config: &KafkaConfig,
        committable: &watch::Sender<BTreeMap<i32, i64>>,
        count: usize,
    ) -> (Vec<i64>, tokio::task::JoinHandle<Result<(), KafkaError>>) {
        let (sender, mut events) = mpsc::channel(10);
        let source = KafkaSource::new(config.clone());
        let offsets = committable.subscribe();
        let reading = tokio::spawn(async move { source.start(sender, offsets).await });
        let mut read = Vec::new();
        for _ in 0..count {
            let event = tokio::time::timeout(Duration::from_secs(60), events.recv())
                .await
                .expect("timed out waiting for a kafka event")
                .unwrap();
            let read_from = event.kafka_offset.unwrap();
            assert_eq!(read_from.partition, 0);
            read.push(read_from.offset);
        }
        (read, reading)
    }

    #[tokio::test]
    async fn source_commits_only_processed_offsets_and_resumes_at_the_checkpoint() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic(TOPIC, 1, 1).unwrap();
        let config = KafkaConfig::new(vec![cluster.bootstrap_servers()], TOPIC);
        publish_events(&config, 3).await;

        let committable = watch::Sender::new(BTreeMap::new());
        let (read, reading) = read_offsets(&config, &committable, 3).await;
        assert_eq!(read, vec![0, 1, 2]);
        committable.send_replace(BTreeMap::from([(0, 2)]));
        drop(committable);
        reading.await.unwrap().unwrap();

        let committable = watch::Sender::new(BTreeMap::new());
        let (read, reading) = read_offsets(&config, &committable, 1).await;
        assert_eq!(read, vec![2], "the third event was never processed");
        drop(committable);
        reading.await.unwrap().unwrap();

        let checkpointed = watch::Sender::new(BTreeMap::from([(0, 1)]));
        let (read, reading) = read_offsets(&config, &checkpointed, 2).await;
        assert_eq!(read, vec![1, 2], "the checkpoint is behind the group");
        drop(checkpointed);
        reading.await.unwrap().unwrap();
    }

    /// Round-trip through a real broker. Needs docker; run with:
    /// `cargo test -p fluvius-connectors --features kafka -- --ignored kafka_broker`
    #[tokio::test]
    #[ignore]
    async fn kafka_broker_roundtrip() {
        use std::process::Command;

        let name = "fluvius-kafka-test";
        let _ = Command::new("docker").args(["rm", "-f", name]).output();
        let run = Command::new("docker")
            .args([
                "run",
                "--rm",
                "-d",
                "--name",
                name,
                "-p",
                "19092:19092",
                "docker.redpanda.com/redpandadata/redpanda:latest",
                "redpanda",
                "start",
                "--overprovisioned",
                "--smp",
                "1",
                "--memory",
                "512M",
                "--reserve-memory",
                "0M",
                "--node-id",
                "0",
                "--check=false",
                "--kafka-addr",
                "PLAINTEXT://0.0.0.0:19092",
                "--advertise-kafka-addr",
                "PLAINTEXT://127.0.0.1:19092",
            ])
            .output()
            .expect("docker run");
        assert!(run.status.success(), "docker run failed: {run:?}");

        // let the broker come up
        tokio::time::sleep(Duration::from_secs(8)).await;

        // create the topic up front so the consumer does not hit UnknownTopicOrPartition
        let created = Command::new("docker")
            .args(["exec", name, "rpk", "topic", "create", "fluvius-events"])
            .output()
            .expect("rpk topic create");
        assert!(created.status.success(), "topic create failed: {created:?}");

        let config = KafkaConfig::new(vec!["127.0.0.1:19092".into()], "fluvius-events")
            .with_group("fluvius-test");
        let sink = KafkaSink::new(config.clone()).expect("sink");
        let source = KafkaSource::new(config);

        let (tx, mut rx) = mpsc::channel(16);
        let (_committable, offsets) = watch::channel(BTreeMap::new());
        let consume = tokio::spawn(async move { source.start(tx, offsets).await });

        // give the consumer time to join and subscribe
        tokio::time::sleep(Duration::from_secs(3)).await;

        let output = OutputEvent {
            source_event: Event::now("truck-7", -1.0, 2.0),
            operator: "geofence".into(),
            payload: serde_json::json!({"zone": "depot"}),
        };
        // publish an Event-shaped payload the source can decode
        let event_producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:19092")
            .create()
            .unwrap();
        let event_bytes = serde_json::to_vec(&output.source_event).unwrap();
        event_producer
            .send(
                FutureRecord::<(), _>::to("fluvius-events").payload(&event_bytes),
                Timeout::After(Duration::from_secs(5)),
            )
            .await
            .unwrap();

        let received = tokio::time::timeout(Duration::from_secs(15), rx.recv())
            .await
            .expect("timed out waiting for event")
            .expect("channel closed");
        assert_eq!(received.entity_id, "truck-7");

        // sink also publishes cleanly
        sink.send(&output).await.expect("sink send");

        consume.abort();
        let _ = Command::new("docker").args(["rm", "-f", name]).output();
    }
}
