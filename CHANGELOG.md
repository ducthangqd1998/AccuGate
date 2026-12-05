# Changelog

All notable changes are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). A release tag `vX.Y.Z` publishes the section headed `## [X.Y.Z]`.

## [Unreleased]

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
- Helm chart options for TLS, mounted token files, a ServiceMonitor, a NetworkPolicy, a ServiceAccount and scheduling.
- Release workflow publishing binaries, a multi-architecture image and the chart to GHCR.

### Changed

- The store locks each group separately, so a busy group no longer delays pushes to others.
- Expired series and cumulative sources are reclaimed early and stop constraining new pushes.
- The Helm chart mounts the configuration at `/etc/accugate/config` and rolls the Pod only for startup settings.

### Security

- A protobuf push with a forged length prefix could make the process run out of memory; message size is now bounded by the body.
- A push to an unknown group answers `401` like a bad credential, so group names cannot be probed.

### Breaking changes

- Tokens must be at least 16 characters.
- `accugate_push_requests_total` has a `group` label.
- Helm values require `reloadInterval`, `tls`, `service`, `serviceAccount`, `serviceMonitor` and `networkPolicy`; strict custom values files must add them.
