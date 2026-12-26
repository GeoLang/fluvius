# Fluvius

[![CI](https://github.com/GeoLang/fluvius/actions/workflows/ci.yml/badge.svg)](https://github.com/GeoLang/fluvius/actions)
[![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)

A stream processor in Rust for moving-object events such as GPS tracks, sensor readings and vehicle telemetry, with geofence, proximity, trajectory, aggregation, CEP and map matching operators declared in a TOML topology.

It runs as one `fluvius` binary, with no JVM.

[Documentation](https://geolang.github.io/fluvius/) · [GitHub](https://github.com/GeoLang/fluvius)

## Features

### Spatial operators

- **Geofencing**: enter and exit events per entity and zone. The library takes any polygon. A topology zone is a centre and radius in degrees, drawn as a 64-segment circle, and the `geofence` subcommand takes a bounding box.
- **Proximity alerts**: an alert when two entities come within `radius_m` metres by haversine distance.
- **Trajectory analysis**: speed anomalies above `max_speed_mps`, a stop alert after 30 s at or below 1 m/s, a 3-point smoothed position, and a per-entity summary of distance and average speed when a window closes or the stream ends.
- **Spatial aggregation**: count, sum, mean, max or min per cell of a fixed lon/lat grid. A cell emits and resets once it holds `threshold` events, and the cells below the threshold are emitted when a window closes or the stream ends. In a topology, sum, mean, max and min aggregate the event `speed` over the events that have one. `value` is `null` when none do.
- **Map matching**: snaps each event to the nearest road given in the topology within `max_distance_m`, with a confidence that falls to 0 at that distance, and passes the snapped position downstream. An event with no road in range is marked `unmatched`. Events are matched one at a time, with no sequence model.

### Stream processing

- **Complex event processing**: per-entity pattern sequences within `within_secs`, each step a condition plus an optional `near = [lon, lat, radius_deg]`.
- **Windowing**: tumbling and count windows. `[pipeline.window]` flushes the stateful operators when a window closes. Count windows close when they fill, tumbling windows close against the event-time watermark.
- **Watermarks**: with a window set, the watermark trails the newest event time by `max_lateness_secs`, and an event before the watermark is dropped and counted as late. An event more than `max_future_secs` ahead of the wall clock is dropped with a warning and does not move the watermark.
- **R-tree spatial index**: entity positions kept current from the stream. The proximity operator is its only caller, through a bounding box query.

### Connectors

- **WebSocket**: a source url with a `ws://` or `wss://` scheme is a remote feed the runner connects to, retrying with a doubling delay up to 30 s when the feed drops or refuses. A source given as `host:port`, and every sink, binds a listener and waits for clients instead. `wss://` needs `--features tls`.
- **File**: JSON lines in, JSON lines appended out.
- **Stdout**: sink only, one JSON line per output.
- **Kafka** (rdkafka): consumer source and producer sink over JSON events. `group_id` defaults to `fluvius`. An offset is committed once its event is processed, or with checkpoints on, once a checkpoint covers it. Needs `--features kafka`, which builds a vendored librdkafka with cmake and a C compiler.
- **MQTT** (rumqttc): subscriber source and publisher sink for JSON events over plain TCP. Enable `--features mqtt` and use a `broker_url` such as `mqtt://localhost:1883`. The `tls` feature is for WebSocket feeds. A topology can set `username`, `qos` (0, 1 or 2), `client_id`, and `password_env`. If `password_env` names an unset variable, startup fails. A lost connection is retried like a WebSocket feed, and a run ends once the broker has every output. A broker that refuses the connection fails the run.
- **agora**: [`mqtt-to-agora`](#mqtt-to-agora) sends sensor readings from an MQTT broker to a live map. Needs `--features mqtt`.

A default build rejects a topology that uses Kafka, MQTT or a `wss://` feed at startup and names the missing feature.

### Operations

- **Replay**: `[pipeline.replay]` replaces the source with a recorded file, paced by the event timestamps at any positive speed multiplier or `inf`.
- **Checkpointing**: `[pipeline.checkpoint]` restores every stateful operator at startup and snapshots them on an interval and when the run ends, keeping the last `max_retained` snapshots.
- **Prometheus metrics**: `[pipeline.metrics]` serves `fluvius_events_received_total`, `_emitted_total`, `_filtered_total`, `_late_total`, `_future_total` and `fluvius_processing_time_avg_us` for the life of the run.

## Quick Start

Send two GPS readings for the same truck, one outside the warehouse geofence
and one inside. The output includes an enter event.

```bash
cargo install --path crates/fluvius-cli
cat > events.jsonl <<'EOF'
{"id":"e1","timestamp":"2026-01-01T12:00:00Z","entity_id":"truck-1","lon":9.9,"lat":20.2}
{"id":"e2","timestamp":"2026-01-01T12:01:00Z","entity_id":"truck-1","lon":10.2,"lat":20.2}
EOF
fluvius geofence --input events.jsonl --bounds "10.0,20.0,10.5,20.5" --zone-name warehouse
```

For a [topology file](#topology), use `fluvius run --topology pipeline.toml`.
Enable connector features when the topology needs them:

```bash
# with Kafka, MQTT and wss:// feeds
cargo install --path crates/fluvius-cli --features kafka,mqtt,tls
```

Tagged releases ship prebuilt binaries for Linux and macOS on x86_64 and aarch64, built with default features only.

### Events

Every source reads one JSON event per line or message. `id`, `timestamp` (RFC 3339), `entity_id`, `lon` and `lat` are required. `speed` (m/s), `heading`, `altitude` and `properties` are optional. An event that does not parse is skipped.

```json
{"id":"e1","timestamp":"2026-01-01T12:00:00Z","entity_id":"truck-1","lon":10.0,"lat":20.0,"speed":12.5,"properties":{}}
```

Each output is `{"source_event": {...}, "operator": "<name>", "payload": {...}}`.

## Topology

```toml
[pipeline]
name = "fleet-monitoring"

[pipeline.source]
type = "file"
path = "events.jsonl"

[pipeline.sink]
type = "stdout"

[[pipeline.operators]]
type = "filter"
name = "moving"
condition = "speed > 1.0"

[[pipeline.operators]]
type = "geofence"
name = "depot-zone"
zones = [{ name = "depot", center = [10.0, 20.0], radius = 0.01 }]

[[pipeline.operators]]
type = "proximity"
name = "near"
radius_m = 50.0

[[pipeline.operators]]
type = "trajectory"
name = "tracks"
max_speed_mps = 50.0
```

Every operator takes a `name`. The other keys:

| `type` | Keys |
|--------|------|
| `filter` | `condition` |
| `geofence` | `zones = [{ name, center = [lon, lat], radius }]`, radius in degrees |
| `proximity` | `radius_m` |
| `trajectory` | `max_speed_mps`, `max_buffer` (default 1000) |
| `spatial_agg` | `cell_size_deg`, `function` (`count`, `sum`, `mean`, `max`, `min`), `threshold` |
| `cep` | `pattern = { name, within_secs, steps = [{ name, condition, near }] }`, `near` optional |
| `rate_limit` | `max_per_second` |
| `map_match` | `roads = [{ id, name, geometry = [[lon, lat], ...] }]`, `max_distance_m` (default 50) |

Sources and sinks:

| `type` | Keys |
|--------|------|
| `file` | `path` |
| `websocket` | `url` |
| `kafka` | `brokers`, `topic`, `group_id` (source only) |
| `mqtt` | `broker_url`, `topic`, `username`, `password_env`, `qos`, `client_id` |
| `stdout` | none, sink only |

A `filter` condition is one comparison of three whitespace-separated tokens, either `speed` against a number with `>`, `>=`, `<`, `<=`, `==` or `!=`, or `entity_id` against a quoted name with `==` or `!=`. A `cep` step takes its condition in the same form.

`filter` and `rate_limit` write every event they pass to the sink and drop the rest, so nothing downstream sees a dropped event. `map_match` writes every event, snapped or marked `unmatched`. `rate_limit` is a token bucket over the whole stream, not per entity: it passes `max_per_second` events, bursting up to one second's worth. The stateful operators write only their alerts and pass every event on. When the stream ends they are flushed, which is when `trajectory` writes its per-entity summaries.

A source or sink that fails ends the run with an error and exit code 1.

`[pipeline.window]` flushes the stateful operators when a window closes. `[pipeline.watermark]` only takes effect with a window:

```toml
[pipeline.window]
type = "tumbling"
duration_secs = 10

[pipeline.watermark]
max_lateness_secs = 2
max_future_secs = 60
```

`count` windows take `count`. `max_lateness_secs` defaults to 0 and `max_future_secs` to 60. With a lateness above 0, an event of the next window waits until the current one closes, so its alerts are up to `max_lateness_secs` late. Proximity forgets every position when a window closes, and geofence keeps which zones each entity is in.

`[pipeline.replay]` replaces the source. `speed` is a multiplier over the recording (default 1.0), and `inf` replays as fast as the pipeline accepts events:

```toml
[pipeline.replay]
file = "historical.jsonl"
speed = 10.0
```

`[pipeline.metrics]` serves the counters in Prometheus exposition format for as long as the run lasts. An address it cannot bind fails the run. Set `enabled = false` to keep the section without serving anything. These are the defaults:

```toml
[pipeline.metrics]
enabled = true
bind = "127.0.0.1:9090"
path = "/metrics"
```

`[pipeline.checkpoint]` makes a run resumable. At startup the latest snapshot in `dir` is loaded into every stateful operator by name, and a new one is written every `interval_secs` (default 60) and once when the run ends. A resumed geofence knows which entities were already inside a zone, and a resumed proximity operator knows where everything was. A Kafka source resumes at the offsets in the snapshot, so the events after it are read again:

```toml
[pipeline.checkpoint]
dir = "/var/lib/fluvius/checkpoints"
interval_secs = 30
max_retained = 3
```

Two stateful operators cannot share a name in a checkpointing topology, since the name is the key. A snapshot holds accumulated state only, never configuration, so zones, thresholds and patterns come from the topology file on every start.

### serve

`serve` runs the same wiring against two WebSocket listeners, replacing whatever source and sink the topology declares. `--source-bind` defaults to `127.0.0.1:9001` and `--sink-bind` to `127.0.0.1:9002`.

Send events to the source socket as JSON, one per message. Every output is broadcast to the clients connected to the sink socket at that moment, nothing is buffered. A `[pipeline.replay]` section still replaces the source, so `serve` then broadcasts a recording instead of listening on the source socket.

### Single-operator subcommands

`geofence`, `proximity` and `trajectory` run one operator over a file and print the alerts, with no topology. `run --input events.jsonl --output alerts.jsonl` copies every event through to the output file, and `--min-speed` keeps only events at or above that speed in m/s.

### mqtt-to-agora

Sends sensor readings from an MQTT broker to a live map in [agora](https://github.com/GeoLang/agora). Create a feed on the map with `POST /documents/{id}/feeds` and put its token in `AGORA_FEED_TOKEN`.

```bash
cargo install --path crates/fluvius-cli --features mqtt

# plant/boiler-1/temperature with the payload 71.5
fluvius mqtt-to-agora --broker-url mqtt://localhost:1883 \
  --topic 'plant/{asset}/{kind}' --agora-url ws://localhost:3000/feeds/ws

# devices/th-7/up with the payload {"ts": 1798273800, "data": {"t": 18.5, "h": 40}}
fluvius mqtt-to-agora --broker-url mqtt://localhost:1883 \
  --topic 'devices/{asset}/up' --agora-url ws://localhost:3000/feeds/ws \
  --value temperature=/data/t --value humidity=/data/h --time /ts
```

- `--topic` takes one `{asset}` level, at most one `{kind}` level, and the MQTT wildcards `+` and `#`. Without `{kind}`, every `--value` starts with the kind.
- `--value` is a JSON pointer to a number. A payload that has only some of the values gives readings for those.
- `--time` is a JSON pointer to RFC 3339 text or Unix seconds. Without it a reading gets its arrival time, and retained messages are skipped since their age is unknown.
- `--username`, `--password-env`, `--qos` and `--client-id` are the topology's MQTT keys. Give each process its own `--client-id`, since a broker disconnects the older of two clients with the same one.
- A `wss://` address needs `--features tls`. The broker connection is always plain TCP.

A message that gives no reading is skipped with a warning. Agora takes 200 readings a second from a feed. Up to 8192 readings wait in memory while agora is unreachable or readings arrive faster than that, then the oldest are dropped with a warning. A revoked feed, an invalid token or a refused broker login ends the command with exit code 1.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        fluvius-cli                               │
│  Commands: run │ serve │ geofence │ proximity │ trajectory      │
│            mqtt-to-agora                                        │
├─────────────────────────────────────────────────────────────────┤
│       fluvius-geo              │     fluvius-connectors          │
│  Geofence │ Proximity         │  WebSocket │ File               │
│  Trajectory │ Spatial Agg     │  Kafka │ MQTT                   │
│  Map Matching                 │                                 │
├─────────────────────────────────────────────────────────────────┤
│                       fluvius-core                               │
│  Pipeline │ Operators │ Windows │ Watermarks │ State            │
│  CEP │ Spatial Index │ Checkpoint │ Metrics │ Replay            │
│  Topology DSL                                                   │
└─────────────────────────────────────────────────────────────────┘
```

## License

AGPL-3.0-or-later, see [LICENSE](LICENSE).

Copyright (C) 2026 Grok Image Compression Inc.
