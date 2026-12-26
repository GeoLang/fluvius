use clap::Args;
use fluvius_connectors::agora::{Reading, is_valid_identifier, send_readings};
use fluvius_connectors::mqtt::Subscription;
use jiff::Timestamp;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::topology_run::mqtt_config;

const FEED_TOKEN_VARIABLE: &str = "AGORA_FEED_TOKEN";
const ASSET_LEVEL: &str = "{asset}";
const KIND_LEVEL: &str = "{kind}";
const WAITING_READINGS: usize = 8192;

#[derive(Args)]
pub struct MqttToAgora {
    /// Broker address, such as mqtt://localhost:1883
    #[arg(long)]
    broker_url: String,
    /// Topic with {asset} and optionally {kind} as levels, such as plant/{asset}/{kind}
    #[arg(long)]
    topic: String,
    /// Agora's feed address, such as ws://localhost:3000/feeds/ws. The token comes from AGORA_FEED_TOKEN
    #[arg(long)]
    agora_url: String,
    /// Where a value is in the JSON payload: KIND=/pointer, or /pointer when the topic has {kind}. Repeatable
    #[arg(long = "value")]
    values: Vec<String>,
    /// Where the time is in the JSON payload, as RFC 3339 text or Unix seconds. Arrival time when left out
    #[arg(long)]
    time: Option<String>,
    #[arg(long)]
    username: Option<String>,
    /// Environment variable with the broker password
    #[arg(long)]
    password_env: Option<String>,
    /// 0, 1 or 2
    #[arg(long)]
    qos: Option<u8>,
    #[arg(long)]
    client_id: Option<String>,
}

impl MqttToAgora {
    pub async fn run(self) -> Result<(), String> {
        let layout = MessageLayout::parse(&self.topic, &self.values, self.time)?;
        let token = std::env::var(FEED_TOKEN_VARIABLE)
            .map_err(|_| format!("{FEED_TOKEN_VARIABLE} is not set in the environment"))?;
        let config = mqtt_config(
            &self.broker_url,
            &layout.topic_filter,
            self.username.as_deref(),
            self.password_env.as_deref(),
            self.qos,
            self.client_id.as_deref(),
        )?;
        let mut subscription = Subscription::new(config).map_err(|e| e.to_string())?;
        let (sender, receiver) = broadcast::channel(WAITING_READINGS);

        let receive = async {
            loop {
                let message = subscription
                    .next_message()
                    .await
                    .map_err(|e| e.to_string())?;
                // brokers send the last retained message again on every subscribe, however old it is
                if message.retain && layout.time_pointer.is_none() {
                    continue;
                }
                match layout.readings(&message.topic, &message.payload, Timestamp::now()) {
                    Ok(readings) => {
                        for reading in readings {
                            sender.send(reading).map_err(|e| e.to_string())?;
                        }
                    }
                    Err(e) => eprintln!("Warning: skipping a message on {}: {e}", message.topic),
                }
            }
        };

        tokio::select! {
            result = receive => result,
            result = send_readings(&self.agora_url, &token, receiver) => result.map_err(|e| e.to_string()),
        }
    }
}

#[derive(Debug, PartialEq)]
struct ValueLocation {
    kind: Option<String>,
    pointer: String,
}

#[derive(Debug)]
struct MessageLayout {
    topic_filter: String,
    asset_level: usize,
    kind_level: Option<usize>,
    values: Vec<ValueLocation>,
    time_pointer: Option<String>,
}

fn is_pointer(text: &str) -> bool {
    text.is_empty() || text.starts_with('/')
}

fn parse_value_location(text: &str) -> Result<ValueLocation, String> {
    let (kind, pointer) = match text.split_once('=') {
        _ if is_pointer(text) => (None, text),
        Some((kind, pointer)) if is_valid_identifier(kind) && is_pointer(pointer) => {
            (Some(kind.to_string()), pointer)
        }
        _ => {
            return Err(format!(
                "--value {text:?} must be KIND=/pointer or /pointer"
            ));
        }
    };
    Ok(ValueLocation {
        kind,
        pointer: pointer.to_string(),
    })
}

fn level_position(levels: &[&str], placeholder: &str) -> Result<Option<usize>, String> {
    let mut positions = levels
        .iter()
        .enumerate()
        .filter(|(_, level)| **level == placeholder)
        .map(|(position, _)| position);
    let position = positions.next();
    if positions.next().is_some() {
        return Err(format!("the topic has {placeholder} more than once"));
    }
    Ok(position)
}

impl MessageLayout {
    fn parse(topic: &str, values: &[String], time_pointer: Option<String>) -> Result<Self, String> {
        // the topic of a message from a shared subscription has no $share prefix, so the levels differ
        if topic.starts_with("$share/") {
            return Err("shared subscriptions are not supported".into());
        }
        let levels: Vec<&str> = topic.split('/').collect();
        let asset_level = level_position(&levels, ASSET_LEVEL)?
            .ok_or_else(|| format!("the topic {topic:?} has no {ASSET_LEVEL} level"))?;
        let kind_level = level_position(&levels, KIND_LEVEL)?;

        let mut values = values
            .iter()
            .map(|text| parse_value_location(text))
            .collect::<Result<Vec<_>, _>>()?;
        if values.is_empty() && kind_level.is_some() {
            values.push(parse_value_location("")?);
        }
        let named = values.iter().filter(|value| value.kind.is_some()).count();
        let expected_named = if kind_level.is_some() {
            0
        } else {
            values.len()
        };
        if values.is_empty() || named != expected_named {
            return Err(format!(
                "a reading's kind comes from {KIND_LEVEL} in the topic or from KIND in every --value"
            ));
        }
        if kind_level.is_some() && values.len() > 1 {
            return Err(format!(
                "a topic with {KIND_LEVEL} takes one --value, more would have the same kind"
            ));
        }
        if let Some(pointer) = time_pointer.as_deref()
            && !is_pointer(pointer)
        {
            return Err(format!("--time {pointer:?} must start with /"));
        }

        let topic_filter = levels
            .iter()
            .map(|level| match *level {
                ASSET_LEVEL | KIND_LEVEL => "+",
                level => level,
            })
            .collect::<Vec<_>>()
            .join("/");
        Ok(Self {
            topic_filter,
            asset_level,
            kind_level,
            values,
            time_pointer,
        })
    }

    fn readings(
        &self,
        topic: &str,
        payload: &[u8],
        arrived: Timestamp,
    ) -> Result<Vec<Reading>, String> {
        let levels: Vec<&str> = topic.split('/').collect();
        let asset = levels[self.asset_level];
        let topic_kind = self.kind_level.map(|level| levels[level]);
        for identifier in [Some(asset), topic_kind].into_iter().flatten() {
            if !is_valid_identifier(identifier) {
                return Err(format!(
                    "{identifier:?} is empty, has spaces or is longer than 128 bytes"
                ));
            }
        }

        let payload: Value = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
        let at = match self.time_pointer.as_deref() {
            Some(pointer) => reading_time(&payload, pointer)?,
            None => arrived,
        };
        let mut readings = Vec::new();
        for ValueLocation { kind, pointer } in &self.values {
            // devices often send only the values that changed
            let Some(value) = payload.pointer(pointer).filter(|value| !value.is_null()) else {
                continue;
            };
            let value = value
                .as_f64()
                .ok_or_else(|| format!("{value} at {pointer:?} is not a number"))?;
            let kind = kind.as_deref().or(topic_kind).ok_or("no kind")?;
            readings.push(Reading {
                asset: asset.to_string(),
                kind: kind.to_string(),
                value,
                at: at.to_string(),
            });
        }
        if readings.is_empty() {
            return Err("the payload has none of the values".into());
        }
        Ok(readings)
    }
}

fn reading_time(payload: &Value, pointer: &str) -> Result<Timestamp, String> {
    let time = payload
        .pointer(pointer)
        .ok_or_else(|| format!("no time at {pointer:?}"))?;
    match time {
        Value::String(text) => text.parse().map_err(|e: jiff::Error| e.to_string()),
        Value::Number(seconds) => seconds
            .as_f64()
            .and_then(|seconds| jiff::SignedDuration::try_from_secs_f64(seconds).ok())
            .and_then(|since_epoch| Timestamp::from_duration(since_epoch).ok())
            .ok_or_else(|| format!("{seconds} is not a time in Unix seconds")),
        other => Err(format!("{other} is not a time")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(topic: &str, values: &[&str], time: Option<&str>) -> Result<MessageLayout, String> {
        let values: Vec<String> = values.iter().map(|text| text.to_string()).collect();
        MessageLayout::parse(topic, &values, time.map(str::to_string))
    }

    fn arrived() -> Timestamp {
        "2026-12-26T12:00:00Z".parse().unwrap()
    }

    fn reading(asset: &str, kind: &str, value: f64, at: &str) -> Reading {
        Reading {
            asset: asset.into(),
            kind: kind.into(),
            value,
            at: at.into(),
        }
    }

    #[test]
    fn a_bare_number_is_read_with_asset_and_kind_from_the_topic() {
        let layout = layout("plant/+/{asset}/{kind}", &[], None).unwrap();
        assert_eq!(layout.topic_filter, "plant/+/+/+");
        assert_eq!(
            layout.readings("plant/hall-2/pump-1/temperature", b"21.5", arrived()),
            Ok(vec![reading(
                "pump-1",
                "temperature",
                21.5,
                "2026-12-26T12:00:00Z"
            )])
        );
    }

    #[test]
    fn several_values_are_read_from_one_payload_at_its_time() {
        let layout = layout(
            "devices/{asset}/up",
            &["temperature=/data/t", "humidity=/data/h", "co2=/data/co2"],
            Some("/ts"),
        )
        .unwrap();
        for (time, expected) in [
            (r#""2026-12-26T09:30:00+01:00""#, "2026-12-26T08:30:00Z"),
            ("1798273800", "2026-12-26T08:30:00Z"),
            ("1798273800.5", "2026-12-26T08:30:00.5Z"),
        ] {
            let payload = format!(r#"{{"ts": {time}, "data": {{"t": 21, "h": 40.5}}}}"#);
            assert_eq!(
                layout.readings("devices/th-7/up", payload.as_bytes(), arrived()),
                Ok(vec![
                    reading("th-7", "temperature", 21.0, expected),
                    reading("th-7", "humidity", 40.5, expected),
                ])
            );
        }
    }

    #[test]
    fn a_message_agora_cannot_store_is_an_error() {
        let bare = layout("{asset}/{kind}", &[], None).unwrap();
        for (topic, payload) in [
            ("pump 1/temperature", "21.5"),
            ("/temperature", "21.5"),
            ("pump-1/temperature", "\"on\""),
            ("pump-1/temperature", "null"),
            ("pump-1/temperature", "not json"),
        ] {
            let answer = bare.readings(topic, payload.as_bytes(), arrived());
            assert!(answer.is_err(), "{topic} {payload} gave {answer:?}");
        }

        let timed = layout("{asset}", &["level=/v"], Some("/ts")).unwrap();
        for payload in [
            r#"{"v": 1}"#,
            r#"{"v": 1, "ts": "yesterday"}"#,
            r#"{"v": 1, "ts": 1798273800000}"#,
        ] {
            let answer = timed.readings("tank-1", payload.as_bytes(), arrived());
            assert!(answer.is_err(), "{payload} gave {answer:?}");
        }
    }

    #[test]
    fn a_layout_without_one_source_for_the_kind_is_an_error() {
        for (topic, values, time) in [
            ("plant/{kind}", vec![], None),
            ("{asset}/{asset}/{kind}", vec![], None),
            ("$share/group/{asset}/{kind}", vec![], None),
            ("{asset}", vec![], None),
            ("{asset}", vec!["/value"], None),
            ("{asset}", vec!["t=/t", "/h"], None),
            ("{asset}/{kind}", vec!["t=/t"], None),
            ("{asset}/{kind}", vec!["/t", "/h"], None),
            ("{asset}", vec!["t=value"], None),
            ("{asset}", vec!["t=/t"], Some("ts")),
        ] {
            assert!(layout(topic, &values, time).is_err(), "{topic} {values:?}");
        }
    }
}
