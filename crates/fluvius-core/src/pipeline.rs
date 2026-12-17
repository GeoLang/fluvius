//! Stream processing pipeline — connects sources, operators, and sinks.

use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

use crate::checkpoint::CheckpointManager;
use crate::event::{Event, OutputEvent};
use crate::metrics::Metrics;
use crate::operator::{MapOperator, StatefulOperator};
use crate::state::StateStore;
use crate::watermark::Watermark;
use crate::window::{Window, WindowManager, WindowStrategy};

/// State store key for the open windows. Stateful stages are keyed by their own name,
/// and the dot keeps this out of that space.
const WINDOW_STATE_KEY: &str = "pipeline.windows";
const KAFKA_STATE_KEY: &str = "pipeline.kafka";

/// One step in a pipeline's operator chain.
pub enum Stage {
    /// Stateless operator. Producing no output drops the event and stops the chain,
    /// so this is how filtering is expressed.
    Map(Arc<dyn MapOperator>),
    /// Stateful operator. Emits zero or more outputs and never drops the event:
    /// geofence, proximity and friends alert on what they see, they don't filter.
    Stateful(Box<dyn StatefulOperator>),
}

/// A processing pipeline that connects a source channel to operators and a sink.
pub struct Pipeline {
    name: String,
    stages: Vec<Stage>,
    windowing: Option<Windowing>,
    metrics: Metrics,
    checkpoints: Option<Checkpoints>,
    kafka: Option<KafkaProgress>,
    committable_offsets: watch::Sender<BTreeMap<i32, i64>>,
}

struct Windowing {
    windows: WindowManager,
    watermark: Watermark,
    max_future: SignedDuration,
}

#[derive(Serialize, Deserialize)]
struct KafkaProgress {
    topic: String,
    next_offset_by_partition: BTreeMap<i32, i64>,
}

struct SinkClosed;

/// Where periodic checkpoints go and how often they are written.
struct Checkpoints {
    manager: CheckpointManager,
    interval: std::time::Duration,
}

impl Pipeline {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            stages: Vec::new(),
            windowing: None,
            metrics: Metrics::new(),
            checkpoints: None,
            kafka: None,
            committable_offsets: watch::Sender::new(BTreeMap::new()),
        }
    }

    /// Write a checkpoint of every stateful stage and the open windows at `interval`
    /// and once more when the run ends. The stage name is the key, so two stateful
    /// stages cannot share one.
    pub fn set_checkpoints(
        &mut self,
        manager: CheckpointManager,
        interval: std::time::Duration,
    ) -> Result<(), String> {
        if let Some(name) = self.duplicate_stateful_stage_name() {
            return Err(format!(
                "checkpointing keys state by stage name and two stages are named {name:?}"
            ));
        }
        self.checkpoints = Some(Checkpoints { manager, interval });
        Ok(())
    }

    fn duplicate_stateful_stage_name(&self) -> Option<&str> {
        let mut seen = std::collections::HashSet::new();
        self.stages
            .iter()
            .filter_map(|stage| match stage {
                Stage::Stateful(op) => Some(op.name()),
                Stage::Map(_) => None,
            })
            .find(|name| !seen.insert(*name))
    }

    /// Put every stateful stage back to the state the store holds for its name.
    pub fn restore_from(&mut self, store: &StateStore) {
        for stage in &mut self.stages {
            let Stage::Stateful(op) = stage else {
                continue;
            };
            if let Some(entry) = store.get(op.name()) {
                op.restore(entry.value);
            }
        }
        if let (Some(windowing), Some(entry)) = (&mut self.windowing, store.get(WINDOW_STATE_KEY)) {
            windowing.windows.restore(entry.value);
        }
        if let Some(entry) = store.get(KAFKA_STATE_KEY) {
            self.kafka = crate::operator::restored("kafka offsets", entry.value);
        }
    }

    pub fn track_kafka_offsets(&mut self, topic: &str) -> watch::Receiver<BTreeMap<i32, i64>> {
        let next_offset_by_partition = self
            .kafka
            .take()
            .filter(|restored| restored.topic == topic)
            .map(|restored| restored.next_offset_by_partition)
            .unwrap_or_default();
        self.committable_offsets
            .send_replace(next_offset_by_partition.clone());
        self.kafka = Some(KafkaProgress {
            topic: topic.to_string(),
            next_offset_by_partition,
        });
        self.committable_offsets.subscribe()
    }

    /// The counters this pipeline updates as it runs. The handle is shared, so a
    /// metrics endpoint holding one sees the counts move.
    pub fn metrics(&self) -> Metrics {
        self.metrics.clone()
    }

    /// Expire stateful stages when a window closes, using event-time watermarks. Late
    /// events past `max_lateness` are dropped, and so are events more than `max_future`
    /// ahead of the wall clock.
    pub fn set_window(
        &mut self,
        strategy: WindowStrategy,
        max_lateness: SignedDuration,
        max_future: SignedDuration,
    ) {
        self.windowing = Some(Windowing {
            windows: WindowManager::new(strategy),
            watermark: Watermark::new(max_lateness),
            max_future,
        });
    }

    /// Append a stage to the operator chain.
    pub fn add_stage(&mut self, stage: Stage) {
        self.stages.push(stage);
    }

    /// Add a stateless operator to the pipeline.
    pub fn add_operator(&mut self, op: Arc<dyn MapOperator>) {
        self.add_stage(Stage::Map(op));
    }

    /// Get pipeline name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Run the pipeline, processing events from the receiver and sending outputs to the sender.
    /// Returns once the input channel closes, after flushing the stateful stages.
    pub async fn run(
        &mut self,
        mut input: mpsc::Receiver<Event>,
        output: mpsc::Sender<OutputEvent>,
    ) -> Metrics {
        let metrics = self.metrics.clone();
        let mut checkpoints = self.checkpoints.take();
        // interval_at skips the immediate first tick, a checkpoint of nothing
        let mut ticker = checkpoints.as_ref().map(|c| {
            tokio::time::interval_at(tokio::time::Instant::now() + c.interval, c.interval)
        });

        loop {
            let received = match ticker.as_mut() {
                Some(ticker) => tokio::select! {
                    received = input.recv() => received,
                    _ = ticker.tick() => {
                        self.write_checkpoint(&mut checkpoints);
                        continue;
                    }
                },
                None => input.recv().await,
            };
            let Some(event) = received else {
                break;
            };

            let kafka_offset = event.kafka_offset;
            if self.process(event, &output).await.is_err() {
                return metrics;
            }
            if let (Some(kafka), Some(read)) = (&mut self.kafka, kafka_offset) {
                kafka
                    .next_offset_by_partition
                    .insert(read.partition, read.offset + 1);
                if checkpoints.is_none() {
                    self.committable_offsets
                        .send_replace(kafka.next_offset_by_partition.clone());
                }
            }
        }

        // written before the closing flush, so the state a resume sees is the live
        // state a crash would have left, the same state the periodic writes capture
        self.write_checkpoint(&mut checkpoints);
        let _ = self.close_all_windows(&output).await;
        self.checkpoints = checkpoints;
        metrics
    }

    async fn process(
        &mut self,
        event: Event,
        output: &mpsc::Sender<OutputEvent>,
    ) -> Result<(), SinkClosed> {
        let metrics = &self.metrics;
        let stages = &mut self.stages;
        metrics.inc_received();

        let Some(Windowing {
            windows,
            watermark,
            max_future,
        }) = &mut self.windowing
        else {
            run_stages(stages, event, output, metrics).await?;
            return Ok(());
        };

        if event.timestamp.duration_since(Timestamp::now()) > *max_future {
            eprintln!(
                "Warning: dropping event {} of {}, its timestamp {} is ahead of the clock",
                event.id, event.entity_id, event.timestamp
            );
            metrics.inc_future();
            return Ok(());
        }
        if !watermark.advance(&event.timestamp) {
            metrics.inc_late();
            return Ok(());
        }

        let (arrival_stages, windowed_stages) = split_at_first_stateful(stages);
        for window in windows.expire(watermark.current()) {
            close_window(window, windowed_stages, output, metrics).await?;
        }
        for waiting in windows.release(watermark.current()) {
            run_stages(windowed_stages, waiting, output, metrics).await?;
        }

        let index = windows.assign(event.timestamp);
        if windows.earlier_windows_closed(index, watermark.current()) {
            run_stages(stages, event, output, metrics).await?;
        } else if let Some(passed) = run_stages(arrival_stages, event, output, metrics).await? {
            windows.hold(index, passed);
        }
        Ok(())
    }

    async fn close_all_windows(
        &mut self,
        output: &mpsc::Sender<OutputEvent>,
    ) -> Result<(), SinkClosed> {
        let open_windows = match &mut self.windowing {
            Some(windowing) => windowing.windows.close_all(),
            None => Vec::new(),
        };
        if open_windows.is_empty() {
            return flush_stateful(&mut self.stages, output, &self.metrics).await;
        }

        let (_, windowed_stages) = split_at_first_stateful(&mut self.stages);
        for window in open_windows {
            close_window(window, windowed_stages, output, &self.metrics).await?;
        }
        Ok(())
    }

    /// Snapshot every stateful stage, the open windows and the Kafka offsets, then write
    /// it to disk.
    fn write_checkpoint(&self, checkpoints: &mut Option<Checkpoints>) {
        let Some(checkpoints) = checkpoints.as_mut() else {
            return;
        };

        let store = StateStore::new();
        for stage in &self.stages {
            if let Stage::Stateful(op) = stage {
                store.set(op.name(), op.snapshot());
            }
        }
        if let Some(windowing) = &self.windowing {
            store.set(WINDOW_STATE_KEY, windowing.windows.snapshot());
        }
        if let Some(kafka) = &self.kafka {
            store.set(KAFKA_STATE_KEY, serde_json::json!(kafka));
        }

        if let Err(e) = checkpoints.manager.checkpoint(&store) {
            eprintln!("checkpoint write failed: {e}");
            return;
        }
        if let Some(kafka) = &self.kafka {
            self.committable_offsets
                .send_replace(kafka.next_offset_by_partition.clone());
        }
    }
}

fn split_at_first_stateful(stages: &mut [Stage]) -> (&mut [Stage], &mut [Stage]) {
    let first_stateful = stages
        .iter()
        .position(|stage| matches!(stage, Stage::Stateful(_)))
        .unwrap_or(stages.len());
    stages.split_at_mut(first_stateful)
}

async fn run_stages(
    stages: &mut [Stage],
    event: Event,
    output: &mpsc::Sender<OutputEvent>,
    metrics: &Metrics,
) -> Result<Option<Event>, SinkClosed> {
    let mut current = Some(event);
    let mut processing_time = std::time::Duration::ZERO;

    for stage in stages {
        let Some(event) = &current else {
            break;
        };
        let started = std::time::Instant::now();
        match stage {
            Stage::Map(op) => {
                let produced = op.process(event);
                processing_time += started.elapsed();
                current = match produced {
                    Some(out) => {
                        let passed = out.source_event.clone();
                        output.send(out).await.map_err(|_| SinkClosed)?;
                        metrics.inc_emitted();
                        Some(passed)
                    }
                    None => {
                        metrics.inc_filtered();
                        None
                    }
                };
            }
            Stage::Stateful(op) => {
                let produced = op.process(event);
                processing_time += started.elapsed();
                for out in produced {
                    output.send(out).await.map_err(|_| SinkClosed)?;
                    metrics.inc_emitted();
                }
            }
        }
    }

    metrics.record_processing_time(processing_time.as_micros() as u64);
    Ok(current)
}

async fn close_window(
    window: Window,
    stages: &mut [Stage],
    output: &mpsc::Sender<OutputEvent>,
    metrics: &Metrics,
) -> Result<(), SinkClosed> {
    for waiting in window.waiting {
        run_stages(stages, waiting, output, metrics).await?;
    }
    flush_stateful(stages, output, metrics).await
}

async fn flush_stateful(
    stages: &mut [Stage],
    output: &mpsc::Sender<OutputEvent>,
    metrics: &Metrics,
) -> Result<(), SinkClosed> {
    for stage in stages.iter_mut() {
        if let Stage::Stateful(op) = stage {
            for out in op.on_window_close() {
                output.send(out).await.map_err(|_| SinkClosed)?;
                metrics.inc_emitted();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::KafkaOffset;
    use crate::operator::{FilterOperator, RateLimiter};

    const ONE_MINUTE: SignedDuration = SignedDuration::from_secs(60);

    #[tokio::test]
    async fn test_pipeline_basic() {
        let mut pipeline = Pipeline::new("test");
        pipeline.add_operator(Arc::new(FilterOperator::new("pass_all", |_| true)));

        let (tx_in, rx_in) = mpsc::channel(100);
        let (tx_out, mut rx_out) = mpsc::channel(100);

        // Send events
        let e1 = Event::now("v1", 0.0, 0.0);
        let e2 = Event::now("v2", 1.0, 1.0);
        tx_in.send(e1).await.unwrap();
        tx_in.send(e2).await.unwrap();
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_received(), 2);
        assert_eq!(metrics.events_emitted(), 2);

        let out1 = rx_out.recv().await.unwrap();
        assert_eq!(out1.source_event.entity_id, "v1");
    }

    #[tokio::test]
    async fn test_pipeline_with_filter() {
        let mut pipeline = Pipeline::new("filtered");
        pipeline.add_operator(Arc::new(FilterOperator::new("fast_only", |e: &Event| {
            e.speed.unwrap_or(0.0) > 10.0
        })));

        let (tx_in, rx_in) = mpsc::channel(100);
        let (tx_out, mut rx_out) = mpsc::channel(100);

        tx_in
            .send(Event::now("v1", 0.0, 0.0).with_speed(20.0))
            .await
            .unwrap();
        tx_in
            .send(Event::now("v2", 0.0, 0.0).with_speed(5.0))
            .await
            .unwrap();
        tx_in
            .send(Event::now("v3", 0.0, 0.0).with_speed(30.0))
            .await
            .unwrap();
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_received(), 3);
        assert_eq!(metrics.events_emitted(), 2);
        assert_eq!(metrics.events_filtered(), 1);

        let out1 = rx_out.recv().await.unwrap();
        assert_eq!(out1.source_event.entity_id, "v1");
        let out2 = rx_out.recv().await.unwrap();
        assert_eq!(out2.source_event.entity_id, "v3");
    }

    /// Emits one output per event plus a summary on close, so a single test covers
    /// multi-output stages and the end-of-stream flush.
    struct Counter {
        seen: u64,
    }

    impl StatefulOperator for Counter {
        fn process(&mut self, event: &Event) -> Vec<OutputEvent> {
            self.seen += 1;
            vec![OutputEvent {
                source_event: event.clone(),
                operator: "counter".into(),
                payload: serde_json::json!({"seen": self.seen}),
            }]
        }

        fn on_window_close(&mut self) -> Vec<OutputEvent> {
            let total = self.seen;
            self.seen = 0;
            vec![OutputEvent {
                source_event: Event::now("summary", 0.0, 0.0),
                operator: "counter".into(),
                payload: serde_json::json!({"total": total}),
            }]
        }

        fn name(&self) -> &str {
            "counter"
        }

        fn snapshot(&self) -> serde_json::Value {
            serde_json::json!(self.seen)
        }

        fn restore(&mut self, state: serde_json::Value) {
            if let Some(seen) = crate::operator::restored("counter", state) {
                self.seen = seen;
            }
        }
    }

    #[tokio::test]
    async fn test_pipeline_filter_then_stateful() {
        let mut pipeline = Pipeline::new("mixed");
        pipeline.add_operator(Arc::new(FilterOperator::new("fast_only", |e: &Event| {
            e.speed.unwrap_or(0.0) > 10.0
        })));
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));

        let (tx_in, rx_in) = mpsc::channel(100);
        let (tx_out, mut rx_out) = mpsc::channel(100);

        for speed in [20.0, 5.0, 30.0] {
            tx_in
                .send(Event::now("v1", 0.0, 0.0).with_speed(speed))
                .await
                .unwrap();
        }
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_received(), 3);
        assert_eq!(metrics.events_filtered(), 1);
        // 2 filter passes + 2 counter outputs + 1 close summary
        assert_eq!(metrics.events_emitted(), 5);

        let mut outputs = Vec::new();
        while let Some(out) = rx_out.recv().await {
            outputs.push(out);
        }
        let counted: Vec<_> = outputs.iter().filter(|o| o.operator == "counter").collect();
        assert_eq!(counted.len(), 3);
        assert_eq!(counted[2].payload["total"], 2);
    }

    #[tokio::test]
    async fn test_stateful_stage_does_not_drop_events() {
        let mut pipeline = Pipeline::new("rate_limited");
        pipeline.add_stage(Stage::Stateful(Box::new(RateLimiter::new("limit", 1))));
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));

        let (tx_in, rx_in) = mpsc::channel(100);
        let (tx_out, mut rx_out) = mpsc::channel(100);

        tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
        tx_in.send(Event::now("v1", 1.0, 1.0)).await.unwrap();
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_filtered(), 0);

        let mut counted = 0;
        while let Some(out) = rx_out.recv().await {
            if out.payload.get("seen").is_some() {
                counted += 1;
            }
        }
        // the rate limiter swallowed its own second output, the downstream stage
        // still saw both events
        assert_eq!(counted, 2);
    }

    /// A pipeline with no stages consumes its input and emits nothing.
    #[tokio::test]
    async fn test_empty_pipeline_emits_nothing() {
        let mut pipeline = Pipeline::new("empty");
        assert_eq!(pipeline.name(), "empty");

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_received(), 1);
        assert_eq!(metrics.events_emitted(), 0);
        assert!(rx_out.recv().await.is_none());
    }

    /// A filter placed after a stateful stage no longer shields it: stage order is
    /// what decides which events reach the operator.
    #[tokio::test]
    async fn test_stage_order_decides_what_the_operator_sees() {
        let mut pipeline = Pipeline::new("filter_last");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline.add_operator(Arc::new(FilterOperator::new("fast_only", |e: &Event| {
            e.speed.unwrap_or(0.0) > 10.0
        })));

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        for speed in [20.0, 5.0] {
            tx_in
                .send(Event::now("v1", 0.0, 0.0).with_speed(speed))
                .await
                .unwrap();
        }
        drop(tx_in);

        pipeline.run(rx_in, tx_out).await;

        let mut outputs = Vec::new();
        while let Some(out) = rx_out.recv().await {
            outputs.push(out);
        }
        let total = outputs
            .iter()
            .find(|o| o.payload.get("total").is_some())
            .expect("close summary");
        assert_eq!(total.payload["total"], 2, "the counter saw the slow event");
    }

    /// Stateful stages are flushed in order when the stream ends.
    #[tokio::test]
    async fn test_close_flushes_every_stateful_stage() {
        let mut pipeline = Pipeline::new("two_counters");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
        drop(tx_in);

        pipeline.run(rx_in, tx_out).await;

        let mut summaries = 0;
        while let Some(out) = rx_out.recv().await {
            if out.payload.get("total").is_some() {
                summaries += 1;
            }
        }
        assert_eq!(summaries, 2);
    }

    /// If the sink goes away the run stops instead of blocking forever.
    #[tokio::test]
    async fn test_run_stops_when_the_sink_is_dropped() {
        let mut pipeline = Pipeline::new("dead_sink");
        pipeline.add_operator(Arc::new(FilterOperator::new("pass_all", |_| true)));

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, rx_out) = mpsc::channel(10);
        drop(rx_out);

        for _ in 0..3 {
            tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
        }
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_emitted(), 0);
        assert_eq!(metrics.events_received(), 1, "gave up on the first send");
    }

    /// A stateless stage hands the event it emitted to the next stage, so a
    /// transform is visible downstream.
    #[tokio::test]
    async fn test_map_stage_feeds_its_output_downstream() {
        use crate::operator::TransformOperator;

        let mut pipeline = Pipeline::new("transform_then_filter");
        pipeline.add_operator(Arc::new(TransformOperator::new("boost", |e: &Event| {
            let mut cloned = e.clone();
            cloned.speed = Some(cloned.speed.unwrap_or(0.0) + 100.0);
            cloned
        })));
        pipeline.add_operator(Arc::new(FilterOperator::new("fast_only", |e: &Event| {
            e.speed.unwrap_or(0.0) > 50.0
        })));

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        tx_in
            .send(Event::now("v1", 0.0, 0.0).with_speed(1.0))
            .await
            .unwrap();
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(
            metrics.events_filtered(),
            0,
            "the boost got it past the filter"
        );
        assert_eq!(metrics.events_emitted(), 2);

        let boosted = rx_out.recv().await.unwrap();
        assert_eq!(boosted.source_event.speed, Some(101.0));
    }

    #[tokio::test]
    async fn tumbling_window_flushes_stateful_when_it_closes() {
        let mut pipeline = Pipeline::new("windows");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline.set_window(
            WindowStrategy::Tumbling {
                duration: SignedDuration::from_secs(10),
            },
            SignedDuration::from_secs(0),
            ONE_MINUTE,
        );

        let ts = Timestamp::from_second(1000).unwrap();
        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        tx_in.send(Event::new("v1", 0.0, 0.0, ts)).await.unwrap();
        tx_in
            .send(Event::new(
                "v1",
                0.0,
                0.0,
                ts + SignedDuration::from_secs(11),
            ))
            .await
            .unwrap();
        drop(tx_in);

        pipeline.run(rx_in, tx_out).await;

        let mut totals = Vec::new();
        while let Some(out) = rx_out.recv().await {
            if let Some(t) = out.payload.get("total") {
                totals.push(t.as_u64().unwrap());
            }
        }
        // first window closes on the second event; end of stream flushes the next
        assert_eq!(totals, vec![1, 1]);
    }

    #[tokio::test]
    async fn count_window_flushes_stateful_when_it_fills() {
        let mut pipeline = Pipeline::new("count-windows");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline.set_window(
            WindowStrategy::Count { size: 3 },
            SignedDuration::from_secs(0),
            ONE_MINUTE,
        );

        let ts = Timestamp::from_second(1000).unwrap();
        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        for i in 0..4 {
            tx_in
                .send(Event::new(
                    "v1",
                    0.0,
                    0.0,
                    ts + SignedDuration::from_secs(i),
                ))
                .await
                .unwrap();
        }
        drop(tx_in);

        pipeline.run(rx_in, tx_out).await;

        let mut totals = Vec::new();
        while let Some(out) = rx_out.recv().await {
            if let Some(t) = out.payload.get("total") {
                totals.push(t.as_u64().unwrap());
            }
        }
        // first count window closes on the 4th event; end of stream flushes the rest
        assert_eq!(totals, vec![3, 1]);
    }

    /// A run long enough to cross the interval writes a checkpoint while it is still
    /// reading, not only when the stream ends.
    #[tokio::test]
    async fn checkpoints_are_written_on_the_interval_as_well_as_at_the_end() {
        const INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

        let dir = tempfile::tempdir().unwrap();
        let mut pipeline = Pipeline::new("ticking");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline
            .set_checkpoints(CheckpointManager::new(dir.path(), 10).unwrap(), INTERVAL)
            .unwrap();

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, _rx_out) = mpsc::channel(10);
        let feed = tokio::spawn(async move {
            for _ in 0..3 {
                tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
                tokio::time::sleep(INTERVAL * 2).await;
            }
        });

        pipeline.run(rx_in, tx_out).await;
        feed.await.unwrap();

        let written = std::fs::read_dir(dir.path()).unwrap().count();
        assert!(
            written > 1,
            "one per interval plus the closing one: {written}"
        );
    }

    #[test]
    fn test_checkpointing_rejects_two_stateful_stages_sharing_a_name() {
        let dir = tempfile::tempdir().unwrap();
        let mut pipeline = Pipeline::new("clashing");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));

        let err = pipeline
            .set_checkpoints(
                CheckpointManager::new(dir.path(), 3).unwrap(),
                std::time::Duration::from_secs(60),
            )
            .err()
            .unwrap();
        assert!(err.contains("counter"), "{err}");
    }

    /// The whole round trip through a checkpoint file: one pipeline writes, a fresh
    /// one restores and carries on from the count it inherited.
    #[tokio::test]
    async fn a_fresh_pipeline_restores_the_stage_state_of_an_earlier_run() {
        let dir = tempfile::tempdir().unwrap();

        let mut first = Pipeline::new("first");
        first.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        first
            .set_checkpoints(
                CheckpointManager::new(dir.path(), 3).unwrap(),
                std::time::Duration::from_secs(3600),
            )
            .unwrap();

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        for _ in 0..2 {
            tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
        }
        drop(tx_in);
        first.run(rx_in, tx_out).await;
        while rx_out.recv().await.is_some() {}

        let store = StateStore::new();
        CheckpointManager::new(dir.path(), 3)
            .unwrap()
            .restore_latest(&store)
            .unwrap()
            .expect("the first run wrote a checkpoint");

        let mut second = Pipeline::new("second");
        second.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        second.restore_from(&store);

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        tx_in.send(Event::now("v1", 0.0, 0.0)).await.unwrap();
        drop(tx_in);
        second.run(rx_in, tx_out).await;

        let first_output = rx_out.recv().await.unwrap();
        assert_eq!(
            first_output.payload["seen"], 3,
            "the counter carried on from two"
        );
    }

    #[tokio::test]
    async fn late_events_past_the_watermark_are_dropped() {
        let mut pipeline = Pipeline::new("late");
        pipeline.add_operator(Arc::new(FilterOperator::new("pass", |_| true)));
        pipeline.set_window(
            WindowStrategy::Tumbling {
                duration: SignedDuration::from_secs(10),
            },
            SignedDuration::from_secs(2),
            ONE_MINUTE,
        );

        let ts = Timestamp::from_second(100).unwrap();
        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, _rx_out) = mpsc::channel(10);
        tx_in.send(Event::new("v1", 0.0, 0.0, ts)).await.unwrap();
        tx_in
            .send(Event::new(
                "v2",
                0.0,
                0.0,
                ts - SignedDuration::from_secs(10),
            ))
            .await
            .unwrap();
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_late(), 1);
        assert_eq!(metrics.events_received(), 2);
        assert_eq!(metrics.events_emitted(), 1);
    }

    async fn window_totals(
        strategy: WindowStrategy,
        max_lateness_secs: i64,
        event_seconds: &[i64],
    ) -> Vec<u64> {
        let mut pipeline = Pipeline::new("windows");
        pipeline.add_operator(Arc::new(FilterOperator::new("pass", |_| true)));
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline.set_window(
            strategy,
            SignedDuration::from_secs(max_lateness_secs),
            ONE_MINUTE,
        );

        let (tx_in, rx_in) = mpsc::channel(100);
        let (tx_out, mut rx_out) = mpsc::channel(100);
        for second in event_seconds {
            let at = Timestamp::from_second(*second).unwrap();
            tx_in.send(Event::new("v1", 0.0, 0.0, at)).await.unwrap();
        }
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_late(), 0);

        let mut totals = Vec::new();
        while let Some(out) = rx_out.recv().await {
            if let Some(total) = out.payload.get("total") {
                totals.push(total.as_u64().unwrap());
            }
        }
        totals
    }

    const TEN_SECOND_WINDOWS: WindowStrategy = WindowStrategy::Tumbling {
        duration: SignedDuration::from_secs(10),
    };

    #[tokio::test]
    async fn a_summary_leaves_out_events_of_the_next_window_that_arrive_before_it_closes() {
        // 1011 arrives while the 1000 to 1010 window still waits for late events
        let totals = window_totals(TEN_SECOND_WINDOWS, 2, &[1000, 1011, 1009, 1013]).await;
        assert_eq!(totals, vec![2, 2]);
    }

    #[tokio::test]
    async fn the_end_of_the_stream_closes_each_open_window_on_its_own() {
        let totals = window_totals(TEN_SECOND_WINDOWS, 2, &[1000, 1011]).await;
        assert_eq!(totals, vec![1, 1]);
    }

    #[tokio::test]
    async fn a_count_window_holds_nothing_back_for_late_events() {
        let totals = window_totals(WindowStrategy::Count { size: 2 }, 5, &[1000, 1001, 1002]).await;
        assert_eq!(totals, vec![2, 1]);
    }

    #[tokio::test]
    async fn an_event_dated_next_year_does_not_make_later_events_late() {
        let mut pipeline = Pipeline::new("wrong-clock");
        pipeline.add_operator(Arc::new(FilterOperator::new("pass", |_| true)));
        pipeline.set_window(TEN_SECOND_WINDOWS, SignedDuration::from_secs(2), ONE_MINUTE);

        let now = Timestamp::now();
        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        for (entity, at) in [
            ("before", now),
            ("wrong-clock", now + SignedDuration::from_hours(365 * 24)),
            ("after", now + SignedDuration::from_secs(1)),
        ] {
            tx_in.send(Event::new(entity, 0.0, 0.0, at)).await.unwrap();
        }
        drop(tx_in);

        let metrics = pipeline.run(rx_in, tx_out).await;
        assert_eq!(metrics.events_late(), 0);
        assert_eq!(metrics.events_future(), 1);

        let mut passed = Vec::new();
        while let Some(out) = rx_out.recv().await {
            passed.push(out.source_event.entity_id);
        }
        assert_eq!(passed, vec!["before", "after"]);
    }

    fn kafka_event(partition: i32, offset: i64) -> Event {
        let mut event = Event::now("v1", 0.0, 0.0);
        event.kafka_offset = Some(KafkaOffset { partition, offset });
        event
    }

    #[tokio::test]
    async fn kafka_offsets_become_committable_only_once_a_checkpoint_covers_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut pipeline = Pipeline::new("kafka");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        pipeline
            .set_checkpoints(
                CheckpointManager::new(dir.path(), 3).unwrap(),
                std::time::Duration::from_secs(3600),
            )
            .unwrap();
        let committable = pipeline.track_kafka_offsets("gps");

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, mut rx_out) = mpsc::channel(10);
        let run = tokio::spawn(async move { pipeline.run(rx_in, tx_out).await });
        for event in [kafka_event(0, 41), kafka_event(1, 7), kafka_event(0, 42)] {
            tx_in.send(event).await.unwrap();
            rx_out.recv().await.unwrap();
        }
        assert!(committable.borrow().is_empty());

        drop(tx_in);
        run.await.unwrap();
        let expected = BTreeMap::from([(0, 43), (1, 8)]);
        assert_eq!(*committable.borrow(), expected);

        let store = StateStore::new();
        CheckpointManager::new(dir.path(), 3)
            .unwrap()
            .restore_latest(&store)
            .unwrap()
            .expect("the run wrote a checkpoint");
        let mut resumed = Pipeline::new("resumed");
        resumed.restore_from(&store);
        assert_eq!(*resumed.track_kafka_offsets("gps").borrow(), expected);

        let mut other_topic = Pipeline::new("other-topic");
        other_topic.restore_from(&store);
        assert!(
            other_topic
                .track_kafka_offsets("vessels")
                .borrow()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn kafka_offsets_become_committable_after_processing_without_checkpoints() {
        let mut pipeline = Pipeline::new("kafka");
        pipeline.add_stage(Stage::Stateful(Box::new(Counter { seen: 0 })));
        let committable = pipeline.track_kafka_offsets("gps");

        let (tx_in, rx_in) = mpsc::channel(10);
        let (tx_out, _rx_out) = mpsc::channel(10);
        tx_in.send(kafka_event(0, 41)).await.unwrap();
        drop(tx_in);
        pipeline.run(rx_in, tx_out).await;

        assert_eq!(*committable.borrow(), BTreeMap::from([(0, 42)]));
    }
}
