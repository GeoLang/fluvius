//! Topology DSL — declare pipelines from TOML configuration.
//!
//! Example TOML:
//! ```toml
//! [pipeline]
//! name = "vehicle-tracking"
//!
//! [[pipeline.operators]]
//! type = "filter"
//! name = "speed-filter"
//! condition = "speed > 5.0"
//!
//! [[pipeline.operators]]
//! type = "geofence"
//! name = "warehouse-zone"
//! zones = [{ name = "warehouse", center = [10.0, 20.0], radius = 0.01 }]
//!
//! [pipeline.source]
//! type = "websocket"
//! url = "ws://localhost:8080/events"
//!
//! [pipeline.sink]
//! type = "file"
//! path = "output.jsonl"
//! ```

use serde::{Deserialize, Serialize};

/// Top-level topology configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyConfig {
    pub pipeline: PipelineConfig,
}

/// Pipeline configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineConfig {
    pub name: String,
    #[serde(default)]
    pub operators: Vec<OperatorConfig>,
    pub source: Option<SourceConfig>,
    pub sink: Option<SinkConfig>,
    pub metrics: Option<MetricsConfig>,
    pub checkpoint: Option<CheckpointConfig>,
    pub replay: Option<ReplayConfig>,
    pub window: Option<WindowConfig>,
    pub watermark: Option<WatermarkConfig>,
}

/// `[pipeline.window]`, tumbling or count.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowConfig {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub duration_secs: Option<u64>,
    #[serde(default)]
    pub count: Option<usize>,
}

/// `[pipeline.watermark]`, how far behind the newest event, and how far ahead of the
/// clock, an event can be before it is dropped.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatermarkConfig {
    #[serde(default)]
    pub max_lateness_secs: u64,
    #[serde(default = "default_max_future_secs")]
    pub max_future_secs: u64,
}

fn default_max_future_secs() -> u64 {
    60
}

impl Default for WatermarkConfig {
    fn default() -> Self {
        Self {
            max_lateness_secs: 0,
            max_future_secs: default_max_future_secs(),
        }
    }
}

impl WindowConfig {
    pub fn strategy(&self) -> Result<crate::window::WindowStrategy, String> {
        use crate::window::WindowStrategy;
        use jiff::SignedDuration;
        match self.kind.as_str() {
            "tumbling" => {
                let secs = self
                    .duration_secs
                    .filter(|secs| *secs > 0)
                    .ok_or("window type tumbling needs duration_secs above zero")?;
                Ok(WindowStrategy::Tumbling {
                    duration: SignedDuration::from_secs(secs as i64),
                })
            }
            "count" => {
                let size = self.count.ok_or("window type count needs count")?;
                Ok(WindowStrategy::Count { size })
            }
            other => Err(format!(
                "unknown window type {other:?}, expected tumbling or count"
            )),
        }
    }
}

/// Operator definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum OperatorConfig {
    #[serde(rename = "filter")]
    Filter {
        name: String,
        /// Simple expression: "speed > 5.0", "entity_id == 'vehicle1'"
        condition: String,
    },
    #[serde(rename = "geofence")]
    Geofence {
        name: String,
        zones: Vec<ZoneConfig>,
    },
    #[serde(rename = "proximity")]
    Proximity { name: String, radius_m: f64 },
    #[serde(rename = "trajectory")]
    Trajectory {
        name: String,
        /// Speed above which an anomaly alert is emitted, in m/s.
        max_speed_mps: f64,
        #[serde(default = "default_max_buffer")]
        max_buffer: usize,
    },
    #[serde(rename = "rate_limit")]
    RateLimit { name: String, max_per_second: f64 },
    #[serde(rename = "spatial_agg")]
    SpatialAgg {
        name: String,
        cell_size_deg: f64,
        function: String,
        threshold: u64,
    },
    #[serde(rename = "cep")]
    Cep {
        name: String,
        pattern: PatternConfig,
    },
    #[serde(rename = "map_match")]
    MapMatch {
        name: String,
        #[serde(default = "default_match_distance")]
        max_distance_m: f64,
        roads: Vec<RoadConfig>,
    },
}

fn default_match_distance() -> f64 {
    50.0
}

/// One road segment for a map_match operator. `geometry` is lon/lat pairs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoadConfig {
    pub id: String,
    pub name: Option<String>,
    pub geometry: Vec<[f64; 2]>,
}

fn default_max_buffer() -> usize {
    1000
}

/// Zone configuration for geofence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZoneConfig {
    pub name: String,
    pub center: [f64; 2],
    pub radius: f64,
}

/// CEP pattern configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternConfig {
    pub name: String,
    pub within_secs: u64,
    pub steps: Vec<PatternStepConfig>,
}

/// CEP pattern step.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternStepConfig {
    pub name: String,
    pub condition: String,
    pub near: Option<[f64; 3]>, // [lon, lat, radius_deg]
}

/// Source configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum SourceConfig {
    #[serde(rename = "websocket")]
    WebSocket { url: String },
    #[serde(rename = "file")]
    File { path: String },
    #[serde(rename = "kafka")]
    Kafka {
        brokers: Vec<String>,
        topic: String,
        group_id: Option<String>,
    },
    #[serde(rename = "mqtt")]
    Mqtt {
        broker_url: String,
        topic: String,
        username: Option<String>,
        /// Name of an environment variable holding the password. The password itself
        /// never appears in the topology file.
        password_env: Option<String>,
        /// 0, 1 or 2.
        qos: Option<u8>,
        client_id: Option<String>,
    },
}

/// Sink configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum SinkConfig {
    #[serde(rename = "websocket")]
    WebSocket { url: String },
    #[serde(rename = "file")]
    File { path: String },
    #[serde(rename = "kafka")]
    Kafka { brokers: Vec<String>, topic: String },
    #[serde(rename = "mqtt")]
    Mqtt {
        broker_url: String,
        topic: String,
        username: Option<String>,
        /// Name of an environment variable holding the password. The password itself
        /// never appears in the topology file.
        password_env: Option<String>,
        /// 0, 1 or 2.
        qos: Option<u8>,
        client_id: Option<String>,
    },
    #[serde(rename = "stdout")]
    Stdout,
}

/// Metrics endpoint configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,
    /// `host:port` the exposition endpoint listens on.
    #[serde(default = "default_metrics_bind")]
    pub bind: String,
    #[serde(default = "default_metrics_path")]
    pub path: String,
}

fn default_metrics_enabled() -> bool {
    true
}
fn default_metrics_bind() -> String {
    "127.0.0.1:9090".to_string()
}
fn default_metrics_path() -> String {
    "/metrics".to_string()
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: default_metrics_enabled(),
            bind: default_metrics_bind(),
            path: default_metrics_path(),
        }
    }
}

/// Checkpoint configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointConfig {
    pub dir: String,
    #[serde(default = "default_interval_secs")]
    pub interval_secs: u64,
    #[serde(default = "default_max_retained")]
    pub max_retained: usize,
}

fn default_interval_secs() -> u64 {
    60
}
fn default_max_retained() -> usize {
    5
}

/// Replay configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayConfig {
    pub file: String,
    /// Playback multiplier over the recorded timestamps. `inf` replays as fast as
    /// the pipeline can take the events.
    #[serde(default = "default_speed")]
    pub speed: f64,
}

fn default_speed() -> f64 {
    1.0
}

/// Parse a topology from TOML string.
pub fn parse_topology(toml_str: &str) -> Result<TopologyConfig, toml::de::Error> {
    toml::from_str(toml_str)
}

/// Load a topology from a file path.
pub fn load_topology(path: &std::path::Path) -> Result<TopologyConfig, TopologyError> {
    let content = std::fs::read_to_string(path)?;
    let config = parse_topology(&content)?;
    Ok(config)
}

/// Topology loading errors.
#[derive(Debug, thiserror::Error)]
pub enum TopologyError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("TOML parse error: {0}")]
    Parse(#[from] toml::de::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_basic_topology() {
        let toml = r#"
[pipeline]
name = "vehicle-tracking"

[[pipeline.operators]]
type = "filter"
name = "speed-filter"
condition = "speed > 5.0"

[pipeline.source]
type = "websocket"
url = "ws://localhost:8080/events"

[pipeline.sink]
type = "file"
path = "output.jsonl"
"#;
        let config = parse_topology(toml).unwrap();
        assert_eq!(config.pipeline.name, "vehicle-tracking");
        assert_eq!(config.pipeline.operators.len(), 1);
        assert!(config.pipeline.source.is_some());
        assert!(config.pipeline.sink.is_some());
    }

    #[test]
    fn test_parse_window_and_watermark() {
        let toml = r#"
[pipeline]
name = "w"

[pipeline.window]
type = "tumbling"
duration_secs = 10

[pipeline.watermark]
max_lateness_secs = 2

[pipeline.source]
type = "file"
path = "in.jsonl"

[pipeline.sink]
type = "file"
path = "out.jsonl"
"#;
        let config = parse_topology(toml).unwrap();
        let window = config.pipeline.window.expect("window");
        assert_eq!(window.kind, "tumbling");
        assert_eq!(window.duration_secs, Some(10));
        let watermark = config.pipeline.watermark.unwrap();
        assert_eq!(watermark.max_lateness_secs, 2);
        assert_eq!(watermark.max_future_secs, 60);
        assert!(window.strategy().is_ok());
    }

    #[test]
    fn test_window_types_without_per_window_operator_state_are_rejected() {
        for (kind, keys) in [
            ("sliding", "duration_secs = 10\nslide_secs = 5"),
            ("session", "gap_secs = 30"),
        ] {
            let toml = format!(
                "[pipeline]\nname = \"w\"\n\n[pipeline.window]\ntype = \"{kind}\"\n{keys}\n"
            );
            let window = parse_topology(&toml).unwrap().pipeline.window.unwrap();
            let err = window.strategy().unwrap_err();
            assert!(err.contains(kind), "{err}");
            assert!(err.contains("tumbling or count"), "{err}");
        }
    }

    #[test]
    fn test_a_tumbling_window_of_zero_seconds_is_rejected() {
        let toml = "[pipeline]\nname = \"w\"\n\n[pipeline.window]\ntype = \"tumbling\"\nduration_secs = 0\n";
        let window = parse_topology(toml).unwrap().pipeline.window.unwrap();
        let err = window.strategy().unwrap_err();
        assert!(err.contains("duration_secs"), "{err}");
    }

    #[test]
    fn test_parse_trajectory_operator() {
        let toml = r#"
[pipeline]
name = "tracks"

[[pipeline.operators]]
type = "trajectory"
name = "tracks"
max_speed_mps = 50.0
"#;
        let config = parse_topology(toml).unwrap();
        let OperatorConfig::Trajectory {
            max_speed_mps,
            max_buffer,
            ..
        } = &config.pipeline.operators[0]
        else {
            panic!("expected a trajectory operator");
        };
        assert!((max_speed_mps - 50.0).abs() < 1e-10);
        assert_eq!(*max_buffer, 1000);
    }

    #[test]
    fn test_parse_full_topology() {
        let toml = r#"
[pipeline]
name = "iot-fleet"

[[pipeline.operators]]
type = "geofence"
name = "depot-zone"
zones = [{ name = "depot", center = [10.0, 20.0], radius = 0.01 }]

[[pipeline.operators]]
type = "spatial_agg"
name = "density"
cell_size_deg = 0.1
function = "count"
threshold = 10

[[pipeline.operators]]
type = "cep"
name = "stop-start"
[pipeline.operators.pattern]
name = "stop_then_move"
within_secs = 60
steps = [
    { name = "stop", condition = "speed < 1.0" },
    { name = "move", condition = "speed > 5.0" },
]

[pipeline.source]
type = "kafka"
brokers = ["localhost:9092"]
topic = "gps-events"
group_id = "fluvius-fleet"

[pipeline.sink]
type = "mqtt"
broker_url = "mqtt://localhost:1883"
topic = "alerts/geofence"

[pipeline.metrics]
enabled = true
bind = "127.0.0.1:9090"
path = "/metrics"

[pipeline.checkpoint]
dir = "/tmp/fluvius-checkpoints"
interval_secs = 30
max_retained = 3

[pipeline.replay]
file = "historical.jsonl"
speed = 10.0
"#;
        let config = parse_topology(toml).unwrap();
        assert_eq!(config.pipeline.name, "iot-fleet");
        assert_eq!(config.pipeline.operators.len(), 3);
        assert!(config.pipeline.checkpoint.is_some());
        assert!(config.pipeline.replay.is_some());
        assert_eq!(config.pipeline.metrics.unwrap().bind, "127.0.0.1:9090");
    }

    /// A pipeline is legal with no operators and no endpoints; the runner is what
    /// insists on a source and a sink.
    #[test]
    fn test_parse_minimal_pipeline() {
        let config = parse_topology("[pipeline]\nname = \"bare\"\n").unwrap();
        assert!(config.pipeline.operators.is_empty());
        assert!(config.pipeline.source.is_none());
        assert!(config.pipeline.sink.is_none());
        assert!(config.pipeline.checkpoint.is_none());
        assert!(config.pipeline.metrics.is_none());
    }

    #[test]
    fn test_parse_rejects_unknown_operator_type() {
        let err = parse_topology(
            r#"
[pipeline]
name = "p"

[[pipeline.operators]]
type = "teleport"
name = "nope"
"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("teleport"), "{err}");
    }

    #[test]
    fn test_parse_rejects_operator_missing_required_field() {
        // geofence without zones
        let err = parse_topology(
            r#"
[pipeline]
name = "p"

[[pipeline.operators]]
type = "geofence"
name = "depot"
"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("zones"), "{err}");
    }

    #[test]
    fn test_parse_rejects_zone_with_wrong_center_arity() {
        let err = parse_topology(
            r#"
[pipeline]
name = "p"

[[pipeline.operators]]
type = "geofence"
name = "depot"
zones = [{ name = "depot", center = [10.0], radius = 0.01 }]
"#,
        )
        .unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn test_parse_rejects_unknown_source_type() {
        let err = parse_topology(
            r#"
[pipeline]
name = "p"

[pipeline.source]
type = "carrier-pigeon"
url = "nowhere"
"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("carrier-pigeon"), "{err}");
    }

    #[test]
    fn test_parse_rejects_source_missing_field() {
        let err = parse_topology(
            r#"
[pipeline]
name = "p"

[pipeline.source]
type = "kafka"
topic = "gps"
"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("brokers"), "{err}");
    }

    #[test]
    fn test_parse_rejects_malformed_toml() {
        assert!(parse_topology("[pipeline\nname = ").is_err());
        assert!(parse_topology("this is not toml at all {{{").is_err());
    }

    #[test]
    fn test_parse_rejects_missing_pipeline_section() {
        let err = parse_topology("[something_else]\nname = \"p\"\n").unwrap_err();
        assert!(err.to_string().contains("pipeline"), "{err}");
    }

    #[test]
    fn test_parse_rejects_wrong_field_type() {
        let err = parse_topology(
            r#"
[pipeline]
name = "p"

[[pipeline.operators]]
type = "proximity"
name = "near"
radius_m = "one hundred"
"#,
        )
        .unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn test_stdout_sink_needs_no_fields() {
        let config = parse_topology(
            r#"
[pipeline]
name = "p"

[pipeline.sink]
type = "stdout"
"#,
        )
        .unwrap();
        assert!(matches!(config.pipeline.sink, Some(SinkConfig::Stdout)));
    }

    #[test]
    fn test_section_defaults() {
        let config = parse_topology(
            r#"
[pipeline]
name = "p"

[pipeline.metrics]

[pipeline.checkpoint]
dir = "/var/lib/fluvius"

[pipeline.replay]
file = "history.jsonl"
"#,
        )
        .unwrap();
        let metrics = config.pipeline.metrics.unwrap();
        assert!(metrics.enabled);
        assert_eq!(metrics.bind, "127.0.0.1:9090");
        assert_eq!(metrics.path, "/metrics");
        let checkpoint = config.pipeline.checkpoint.unwrap();
        assert_eq!(checkpoint.interval_secs, 60);
        assert_eq!(checkpoint.max_retained, 5);
        let replay = config.pipeline.replay.unwrap();
        assert!((replay.speed - 1.0).abs() < 1e-10);
    }

    /// `inf` is a legal TOML float and is what selects max-speed replay.
    #[test]
    fn test_replay_speed_accepts_infinity() {
        let config = parse_topology(
            r#"
[pipeline]
name = "p"

[pipeline.replay]
file = "history.jsonl"
speed = inf
"#,
        )
        .unwrap();
        assert!(config.pipeline.replay.unwrap().speed.is_infinite());
    }

    #[test]
    fn test_load_topology_reads_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipeline.toml");
        std::fs::write(&path, "[pipeline]\nname = \"from-disk\"\n").unwrap();

        let config = load_topology(&path).unwrap();
        assert_eq!(config.pipeline.name, "from-disk");
    }

    #[test]
    fn test_load_topology_missing_file_is_io_error() {
        let err = load_topology(std::path::Path::new("no/such/pipeline.toml")).unwrap_err();
        assert!(matches!(err, TopologyError::Io(_)), "{err:?}");
    }

    #[test]
    fn test_load_topology_bad_content_is_parse_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.toml");
        std::fs::write(&path, "[pipeline\n").unwrap();

        let err = load_topology(&path).unwrap_err();
        assert!(matches!(err, TopologyError::Parse(_)), "{err:?}");
    }

    /// MQTT credentials and connection options survive a parse and a re-serialize on
    /// both the source and the sink.
    #[test]
    fn test_mqtt_credentials_roundtrip_through_toml() {
        let toml = r#"
[pipeline]
name = "mqtt-creds"

[pipeline.source]
type = "mqtt"
broker_url = "mqtt://localhost:1883"
topic = "sensors/gps"
username = "sensor"
password_env = "FLUVIUS_MQTT_PASSWORD"
qos = 2
client_id = "fluvius-source"

[pipeline.sink]
type = "mqtt"
broker_url = "mqtt://localhost:1883"
topic = "alerts"
username = "alerter"
password_env = "FLUVIUS_MQTT_SINK_PASSWORD"
qos = 0
client_id = "fluvius-sink"
"#;
        let original = parse_topology(toml).unwrap();
        let reparsed = parse_topology(&toml::to_string(&original).unwrap()).unwrap();

        let Some(SourceConfig::Mqtt {
            username,
            password_env,
            qos,
            client_id,
            ..
        }) = &reparsed.pipeline.source
        else {
            panic!("expected an mqtt source");
        };
        assert_eq!(username.as_deref(), Some("sensor"));
        assert_eq!(password_env.as_deref(), Some("FLUVIUS_MQTT_PASSWORD"));
        assert_eq!(*qos, Some(2));
        assert_eq!(client_id.as_deref(), Some("fluvius-source"));

        let Some(SinkConfig::Mqtt {
            username,
            password_env,
            qos,
            client_id,
            ..
        }) = &reparsed.pipeline.sink
        else {
            panic!("expected an mqtt sink");
        };
        assert_eq!(username.as_deref(), Some("alerter"));
        assert_eq!(password_env.as_deref(), Some("FLUVIUS_MQTT_SINK_PASSWORD"));
        assert_eq!(*qos, Some(0));
        assert_eq!(client_id.as_deref(), Some("fluvius-sink"));
    }

    /// The credentials are optional, so an existing broker-only section still parses.
    #[test]
    fn test_mqtt_without_credentials_parses() {
        let config = parse_topology(
            r#"
[pipeline]
name = "bare-mqtt"

[pipeline.sink]
type = "mqtt"
broker_url = "mqtt://localhost:1883"
topic = "alerts"
"#,
        )
        .unwrap();
        let Some(SinkConfig::Mqtt {
            username,
            password_env,
            qos,
            client_id,
            ..
        }) = &config.pipeline.sink
        else {
            panic!("expected an mqtt sink");
        };
        assert!(username.is_none());
        assert!(password_env.is_none());
        assert!(qos.is_none());
        assert!(client_id.is_none());
    }

    /// A parsed topology round-trips, so a config can be re-serialized without loss.
    #[test]
    fn test_topology_roundtrips_through_toml() {
        let original = parse_topology(
            r#"
[pipeline]
name = "roundtrip"

[[pipeline.operators]]
type = "proximity"
name = "near"
radius_m = 250.0

[pipeline.source]
type = "file"
path = "in.jsonl"

[pipeline.sink]
type = "stdout"
"#,
        )
        .unwrap();

        let reparsed = parse_topology(&toml::to_string(&original).unwrap()).unwrap();
        assert_eq!(reparsed.pipeline.name, "roundtrip");
        let OperatorConfig::Proximity { name, radius_m } = &reparsed.pipeline.operators[0] else {
            panic!("expected proximity");
        };
        assert_eq!(name, "near");
        assert!((radius_m - 250.0).abs() < 1e-10);
    }
}
