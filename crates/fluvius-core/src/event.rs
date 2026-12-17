//! Stream events — the fundamental data unit.

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A timestamped event flowing through the stream processor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    /// Unique event identifier.
    pub id: String,
    /// Event timestamp (event time, not processing time).
    #[serde(with = "crate::timestamp_text")]
    pub timestamp: Timestamp,
    /// Entity this event belongs to (e.g., vehicle ID).
    pub entity_id: String,
    /// Longitude.
    pub lon: f64,
    /// Latitude.
    pub lat: f64,
    /// Optional altitude in meters.
    pub altitude: Option<f64>,
    /// Optional heading in degrees.
    pub heading: Option<f64>,
    /// Optional speed in m/s.
    pub speed: Option<f64>,
    /// Additional properties.
    #[serde(default)]
    pub properties: HashMap<String, serde_json::Value>,
    #[serde(skip)]
    pub kafka_offset: Option<KafkaOffset>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KafkaOffset {
    pub partition: i32,
    pub offset: i64,
}

impl Event {
    /// Create a new event with minimal fields.
    pub fn new(entity_id: impl Into<String>, lon: f64, lat: f64, timestamp: Timestamp) -> Self {
        Self {
            id: uuid_v4(),
            timestamp,
            entity_id: entity_id.into(),
            lon,
            lat,
            altitude: None,
            heading: None,
            speed: None,
            properties: HashMap::new(),
            kafka_offset: None,
        }
    }

    /// Create an event with the current time.
    pub fn now(entity_id: impl Into<String>, lon: f64, lat: f64) -> Self {
        Self::new(entity_id, lon, lat, Timestamp::now())
    }

    /// Add a property to the event.
    pub fn with_property(mut self, key: impl Into<String>, value: serde_json::Value) -> Self {
        self.properties.insert(key.into(), value);
        self
    }

    /// Set speed.
    pub fn with_speed(mut self, speed: f64) -> Self {
        self.speed = Some(speed);
        self
    }

    /// Set heading.
    pub fn with_heading(mut self, heading: f64) -> Self {
        self.heading = Some(heading);
        self
    }
}

/// Simple UUID v4 generation without pulling in the uuid crate.
fn uuid_v4() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let rand_part: u64 = nanos as u64 ^ 0xDEAD_BEEF_CAFE_BABE;
    format!("{:016x}-{:08x}", rand_part, nanos)
}

/// Output event emitted by operators.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputEvent {
    /// The triggering event(s).
    pub source_event: Event,
    /// What operator produced this output.
    pub operator: String,
    /// Output payload.
    pub payload: serde_json::Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_event_creation() {
        let event = Event::now("vehicle-1", -73.9857, 40.7484);
        assert_eq!(event.entity_id, "vehicle-1");
        assert!((event.lon - (-73.9857)).abs() < 1e-10);
        assert!((event.lat - 40.7484).abs() < 1e-10);
        assert!(!event.id.is_empty());
    }

    #[test]
    fn test_event_with_properties() {
        let event = Event::now("drone-1", 0.0, 0.0)
            .with_speed(15.0)
            .with_heading(90.0)
            .with_property("battery", serde_json::json!(85));
        assert_eq!(event.speed, Some(15.0));
        assert_eq!(event.heading, Some(90.0));
        assert_eq!(event.properties["battery"], 85);
    }

    #[test]
    fn test_event_serialization() {
        let event = Event::now("test", 1.0, 2.0);
        let json = serde_json::to_string(&event).unwrap();
        let deserialized: Event = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.entity_id, "test");
        assert!((deserialized.lon - 1.0).abs() < 1e-10);
    }

    fn serialized_timestamp(second: i64, nanosecond: i32) -> String {
        let timestamp = Timestamp::new(second, nanosecond).unwrap();
        let json = serde_json::to_value(Event::new("v1", 0.0, 0.0, timestamp)).unwrap();
        json["timestamp"].as_str().unwrap().to_string()
    }

    #[test]
    fn test_event_timestamp_fraction_has_zero_three_six_or_nine_digits() {
        const SEPTEMBER_23_2026: i64 = 1_790_121_600;
        assert_eq!(
            serialized_timestamp(SEPTEMBER_23_2026, 0),
            "2026-09-23T00:00:00Z"
        );
        assert_eq!(
            serialized_timestamp(SEPTEMBER_23_2026, 500_000_000),
            "2026-09-23T00:00:00.500Z"
        );
        assert_eq!(
            serialized_timestamp(SEPTEMBER_23_2026, 123_450_000),
            "2026-09-23T00:00:00.123450Z"
        );
        assert_eq!(
            serialized_timestamp(SEPTEMBER_23_2026, 1),
            "2026-09-23T00:00:00.000000001Z"
        );
    }

    #[test]
    fn test_event_timestamp_with_an_offset_and_a_utc_suffix_deserializes() {
        let expected = Timestamp::new(1_790_121_600, 250_000_000).unwrap();
        for timestamp in [
            "2026-09-23T02:00:00.25+02:00",
            "2026-09-23 00:00:00.250 UTC",
        ] {
            let json = format!(
                r#"{{"id":"e1","timestamp":"{timestamp}","entity_id":"v1","lon":1.0,"lat":2.0,"altitude":null,"heading":null,"speed":null}}"#
            );
            let event: Event = serde_json::from_str(&json).unwrap();
            assert_eq!(event.timestamp, expected, "{timestamp}");
        }
    }

    #[test]
    fn test_event_without_properties_deserializes() {
        let json = r#"{"id":"e1","timestamp":"2026-09-23T00:00:00Z","entity_id":"v1","lon":1.0,"lat":2.0,"altitude":null,"heading":null,"speed":null}"#;
        let event: Event = serde_json::from_str(json).unwrap();
        assert_eq!(event.entity_id, "v1");
        assert!(event.properties.is_empty());
    }
}
