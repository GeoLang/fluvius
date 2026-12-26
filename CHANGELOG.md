# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased] - 2026-08-02

### Added

- 2026-12-26: `fluvius mqtt-to-agora` sends sensor readings from an MQTT broker to a live
  map in agora. The asset and kind come from the topic, the values and the time from the
  payload. Needs the `mqtt` feature.
- 2026-08-30: `[pipeline.checkpoint]` makes a run resumable. `StatefulOperator`
  gained `snapshot` and `restore`, implemented by every stateful operator and by
  the window assigner, and the runner restores the latest checkpoint before the
  first event, then writes one every `interval_secs` and when the run ends.
- 2026-08-30: `[pipeline.metrics]` serves the Prometheus exposition format over
  HTTP for the life of the run. `Pipeline` now updates a shared `Metrics` handle,
  and the section takes a `bind` address in place of `port`.
- 2026-08-30: a websocket source url with a `ws://` or `wss://` scheme is a remote
  feed the runner connects to, reconnecting with a doubling delay capped at 30 s.
  A bare `host:port`, and `serve --source-bind`, still bind a listener. `wss://`
  needs the new `tls` feature.
- 2026-08-30: MQTT source and sink sections take `username`, `password_env`,
  `qos` and `client_id`. `password_env` names an environment variable holding the
  password, and the run fails at startup naming the variable when it is unset.
- `[pipeline.window]` and `[pipeline.watermark]` drive the runner: tumbling,
  sliding, session or count windows expire stateful operators, and events
  older than `max_lateness_secs` are dropped.
- `rate_limit` topology operator, a token bucket over the whole stream that drops
  what it rejects. Backed by `fluvius_core::operator::RateLimitOperator`.
- `[pipeline.replay]` now runs: it replaces the source with a recorded JSON lines
  file paced by the event timestamps, `speed = inf` for max speed.

### Fixed

- 2026-12-26: an MQTT source waited forever when the broker refused its subscription. The
  run fails.
- 2026-12-17: with `max_lateness_secs` above 0, a tumbling window summary also held the
  events of the next window that arrived before it closed. Those events now wait, so
  their alerts are up to `max_lateness_secs` late.
- 2026-12-17: `spatial_agg` discarded the cells below `threshold` when a window closed or
  the stream ended. They are emitted.
- 2026-12-17: one event with a timestamp far in the future made every later event late in
  a windowed topology. An event more than `[pipeline.watermark] max_future_secs` ahead of
  the clock, 60 by default, is dropped and counted in `fluvius_events_future_total`.
- 2026-12-17: a missing input file, a full disk, a taken WebSocket address or a broker
  error ended a run with "Topology complete" and exit code 0. The run fails.
- 2026-12-17: an MQTT broker restart ended the source and the sink, and the last outputs
  of a run could be lost. Both reconnect, and the run waits for the broker to have every
  output.
- 2026-12-17: Kafka offsets were committed when an event was read, so a crash skipped the
  events since the last checkpoint. They are stored in the checkpoint and committed after
  it.
- 2026-12-17: `spatial_agg` mean, min and max treated an event with no speed as speed 0.
  `value` is `null` when no event in the cell has a speed.
- 2026-09-23: the watermark drops an event more than `max_lateness_secs` behind the
  newest event time. It dropped only at twice that, and an out-of-order event
  inside the window moved the watermark back.
- 2026-09-23: an event with no `properties` key deserializes with empty properties
  instead of being rejected.
- 2026-09-16: the readme and landing page still listed k-NN and radius queries on
  the spatial index, removed with `query_nearest` and `query_radius` on 2026-09-02.
  `query_bbox` is the only query left. The readme's sub-second latency claim went
  too, nothing in the repo measures latency.
- Count windows expire when they fill (`count >= size`) instead of comparing a
  wall-clock end against the event-time watermark.

### Changed

- 2026-12-01: jiff 1.0.3 replaces chrono, which cargo-deny flags with RUSTSEC-2026-0543.
  Event times are `jiff::Timestamp` and window durations `jiff::SignedDuration`. Event,
  checkpoint and snapshot JSON keep the same timestamp text, and the CLI alert lines keep
  the `2026-09-23 00:00:00 UTC` form. `WindowStrategy` no longer derives `Serialize` and
  `Deserialize`, since nothing serialized it.
- 2026-11-04: CI and the release workflow call the reusable workflows in
  `GeoLang/.github`. The `fluvius-<target>.tar.gz` archives are unchanged.
- 2026-08-21: proximity looks up neighbours in the R-tree spatial index over a
  bounding box sized from the threshold, instead of scanning every known position.
- 2026-08-16: file sink writes each event as one flushed jsonl line.
- 2026-08-15: docs badge is 187 tests.
- Trajectory emits a `stop` alert when an entity stays below 1 m/s for 30 s,
  and includes a 3-point smoothed position on each update.
- `map_match` is a topology operator: snap each event onto configured road
  segments and forward the snapped coordinates.

- 2026-09-02: docs badge is 193 tests.
- 2026-08-30: docs badge is 208 tests.
- `PipelineConfig::metrics` is now `Option<MetricsConfig>`, so an absent section no
  longer reads as an enabled metrics endpoint.

### Removed

- 2026-12-17: `sliding` and `session` windows. Closing one window reset the operators for
  every other open window, so their summaries were wrong. A topology that names one fails
  at startup. A checkpoint written before this version loses its open windows and its
  `spatial_agg` cells, with a message.
- 2026-09-02: `fluvius_core::edge`, `fluvius_core::predict` and
  `fluvius_core::tenant`. No pipeline, topology or CLI command reached them.
  `SpatialIndex::query_nearest` and `SpatialIndex::query_radius` went with them,
  since only their own tests called them.
- 2026-08-30: `fluvius_core::pipeline::PipelineMetrics`. `Pipeline::run` returns the
  `Metrics` handle it updates, so there is one set of counters rather than two.
- 2026-08-21: `fluvius_core::temporal_join`. No pipeline or topology reached it.

## [0.1.0] - 2026-05-30

### Added

- Initial release.
