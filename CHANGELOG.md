# Changelog

All notable changes are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). A release tag `vX.Y.Z` publishes the section headed `## [X.Y.Z]`.

## [Unreleased]

## [0.2.0] - 2026-12-13

### Added

- Optional state snapshots (`storage.snapshot`): aggregates, cumulative sources, TTL deadlines, retry keys and job freshness are saved at an interval and at shutdown, and restored at startup. A corrupt or incompatible snapshot stops startup and is left unchanged.
- `POST /api/v1/groups/{group}/validate` checks a push without storing it and reports the series it would add or update.
- An `AccuGate-Error-Code` header on `429` responses naming the rate limit or quota that rejected the push, and `accugate_quota_rejections_total`.
- Per-job freshness for Pushgateway jobs (`freshness`) with `accugate_job_stale` and related metrics.
- Group `relabel` rules: `keep`, `drop`, `replace` and `labeldrop`.
- OTLP/HTTP ingestion of gauges and sums at `POST /otlp/{group}/v1/metrics`, enabled with `server.otlp_enabled`.
- Per-metric `bytes`, `sources`, `max_series` and `ttl`, group `utilization`, and `?sort=` and `?limit=` in the status API.
- Configuration reload metrics, such as `accugate_config_last_reload_successful`.
- Example alerting rules with tests, a self-metrics scrape job and a Grafana dashboard in `examples/`.

### Changed

- `push_time_seconds` counts against a `rules.push_time_seconds.max_series` limit; pushes that exceed it now get `429`.
- A reload that sets a metric's `max_series` below the series it holds is rejected, as for group and global limits.
- With `--reload-interval`, a reload rejected only because of live data is retried at each poll and applies once that data expires or is deleted.
- Pushes to large families with TTL no longer scan the family until something in the group can have expired.

### Fixed

- Quotas are checked against a batch's net change, so the order of metric families in a body no longer decides whether a batch that shrinks one metric and grows another is accepted.
- A configuration file error is reported again if it returns after the file was fixed.

### Security

- Build with Go 1.27.5, which fixes GO-2026-7052 in the HTTP/2 server and GO-2026-7038 in `encoding/json`.

## [0.1.0] - 2026-12-06

### Added

- Aggregation modes per group and metric: `counter_mode` and `histogram_mode` accept `reject`, `delta`, `latest` and `cumulative`; `gauge_mode` accepts `latest`, `sum`, `min` and `max`. `cumulative` turns running totals from many producers into one total, with reset detection per source.
- Summaries (`summary_mode: latest`) and untyped metrics (`untyped_mode`).
- Native histograms through protobuf, merged in `delta` and `cumulative` modes across schema changes, and exposed to Prometheus over protobuf scrapes.
- Push bodies in delimited protobuf, text format 1.0.0 and gzip.
- UTF-8 metric and label names with `limits.name_validation: utf8`, escaped for scrapers that do not ask for UTF-8.
- Pushgateway-compatible routes under `/pushgateway/{group}/metrics/job/...` for existing client libraries, with grouping keys, `push_time_seconds` and `DELETE`.
- A JSON status API, `GET /api/v1/groups` and `GET /api/v1/groups/{group}`, reporting quota usage per group and series per metric.
- An optional access log (`server.access_log`).
- `max_series` in metric rules to cap the series of a single metric.
- `DELETE /api/v1/groups/{group}/series?label=value` to drop finished jobs' series.
- Basic authentication with the token as password, for clients that only support it.
- Group scrape tokens that read only their own group.
- Credentials with up to 16 tokens for rotation, and `*_token_file` options that are re-read on reload.
- HTTPS with optional client certificate verification (`server.tls`); certificates rotate on reload.
- `--reload-interval` to apply configuration, token file and certificate changes without a restart; `--version` and `accugate_build_info`.
- A Go memory limit derived from the container memory limit (`--memory-limit-ratio`).
- Per-group push admission (`max_inflight_pushes`), usage and limit gauges, and `accugate_group_last_push_timestamp_seconds`.
- Release workflow publishing binaries and a multi-architecture image to GHCR, tagged `vX.Y.Z`, `X.Y.Z` and `latest`, with an optional Docker Hub mirror. The Helm chart is published from [ducthangqd1998/charts](https://github.com/ducthangqd1998/charts/tree/master/charts/accugate).

### Changed

- The store locks each group separately, so a busy group no longer delays pushes to others.
- Expired series and cumulative sources are reclaimed early and stop constraining new pushes.

### Security

- A protobuf push with a forged length prefix could make the process run out of memory; message size is now bounded by the body.
- A push to an unknown group answers `401` like a bad credential, so group names cannot be probed.

### Breaking changes

- Tokens must be at least 16 characters.
- `accugate_push_requests_total` has a `group` label.
