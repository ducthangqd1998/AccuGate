# Configuration and API

Pass `--config /path/to/accugate.yaml` to load a configuration file. The default is `accugate.yaml` in the working directory. Use `--check-config` with the environment that will run the service to verify syntax, settings and credentials before rollout. `--memory-limit-ratio` (default `0.9`) sets the Go memory limit to that fraction of the container's cgroup memory limit, so garbage collection tightens before the kernel kills the process; `0` disables it, and an explicit `GOMEMLIMIT` takes precedence. `--version` prints the release version, source revision and Go version. The running version is also exported as `accugate_build_info`.

## Server and resource limits

| YAML key | Default | Behavior |
| --- | --- | --- |
| `server.listen` | `127.0.0.1:9091` | HTTP listen address. The Helm chart sets `:9091` for the container. |
| `server.scrape_token_env` or `server.scrape_token_file` | Required | Environment variable or file holding the tokens for scrapes and discovery. |
| `server.admin_token_env` or `server.admin_token_file` | Unset | Environment variable or file holding the tokens that authorize group resets and series deletion. |
| `server.tls.cert_file`, `server.tls.key_file` | Unset | PEM certificate chain and private key. When set, the listener serves HTTPS with TLS 1.2 or newer and HTTP/2. |
| `server.tls.client_ca_file` | Unset | PEM bundle of CAs that sign accepted client certificates. |
| `server.tls.client_auth` | `require` with a client CA, otherwise `none` | `none`, `verify_if_given` or `require`. Client certificates add transport authentication; bearer or basic credentials are still required. |
| `server.discovery_address` | Unset | Enables HTTP discovery with this scrape target in `host:port` form. |
| `server.idempotency_ttl` | `0s` | Enables retry keys when positive. |
| `server.max_idempotency_keys` | `4096` | Maximum number of live retry keys across groups. |
| `server.max_request_bytes` | `262144` | Maximum push body size. |
| `server.max_samples_per_push` | `1000` | Maximum input samples per push, including classic histogram components. |
| `server.max_inflight_pushes` | `32` | Push requests admitted across all groups, including those still sending their body. Bounds buffered bodies to this many times `max_request_bytes`. |
| `server.max_concurrent_pushes` | `8` | Pushes parsing and committing at once across all groups. A push waits for a slot after its body is read, up to `request_timeout`. |
| `server.max_concurrent_scrapes` | `2` | Concurrent group scrapes admitted across all groups. |
| `server.request_timeout` | `10s` | HTTP read and write timeout. |
| `server.otlp_enabled` | `false` | Accepts OTLP/HTTP protobuf metrics at `POST /otlp/{group}/v1/metrics`. See [OTLP](#otlp). |
| `server.access_log` | `false` | Logs one JSON line per request, except `/healthz` and `/readyz`, with method, path, route, status, response bytes, duration and remote address. It can be toggled by a reload. |
| `limits.max_series` | `50000` | Global limit on exported series. |
| `limits.max_state_bytes` | `67108864` | Global limit on logical retained bytes, excluding some Go memory overhead. |
| `limits.max_groups` | `128` | Maximum configured groups. |
| `limits.max_labels_per_series` | `20` | Maximum source labels, excluding the classic histogram bucket label `le`. |
| `limits.max_label_value_bytes` | `1024` | Maximum label value length. |
| `limits.max_name_bytes` | `256` | Maximum metric and label name length. |
| `limits.max_help_bytes` | `4096` | Maximum metric family help length. |
| `limits.max_histogram_buckets` | `100` | Maximum buckets per classic histogram, including `+Inf`. |
| `limits.name_validation` | `legacy` | `legacy` accepts metric and label names of `[a-zA-Z_:][a-zA-Z0-9_:]*`. `utf8` accepts any UTF-8 names, such as OpenTelemetry's `http.server.duration`, as Prometheus 3 does. |

## Groups and policies

Each group requires `token_env` or `token_file` pointing to its push credential. A group can also set `scrape_token_env` or `scrape_token_file`: those tokens read only that group's `/metrics/{group}`, while the server's scrape tokens read every group, self-metrics and discovery. Use group scrape tokens when teams share one AccuGate and must not read each other's metrics. Use distinct tokens for each group, the scraper and the optional admin. Each token must be at least 16 characters of `A-Z a-z 0-9 . _ ~ + / -`, optionally followed by `=` padding. Generate production tokens with at least 32 random bytes, for example `openssl rand -hex 32`. Configuration contains variable names and file paths; secret values are loaded from the environment or the files.

A credential can hold up to 16 tokens separated by commas, spaces or newlines, and accepts any of them. To rotate a token without failed pushes, add the new token, update the producers, then remove the old token. Token files are read at startup and on every reload; with `--reload-interval`, a changed token file is applied without a change to the configuration file, which suits Kubernetes Secret volumes. A relative `*_token_file` path is resolved against the configuration file's directory. Environment variables are read from the process environment, so changing them requires a restart.

Settings are resolved from `defaults` to group overrides and then to exact metric-name rules.

| Key | Default | Behavior |
| --- | --- | --- |
| `max_series` | `10000` | Group series limit, capped by the corresponding global limit. |
| `max_state_bytes` | `16777216` | Group logical memory limit, capped by the corresponding global limit. |
| `max_inflight_pushes` | `4` | Admitted pushes for the group, capped by `server.max_inflight_pushes`. A slow or busy producer can only exhaust its own group's slots. |
| `counter_mode` | `reject` | How pushed counters combine: `delta`, `latest`, `cumulative` or `reject`. See [aggregation modes](#aggregation-modes). |
| `histogram_mode` | `reject` | How pushed histograms combine: `delta`, `latest`, `cumulative` or `reject`. Merging modes require matching classic bucket boundaries, and for native histograms the same zero threshold, within a family. Native histograms with different schemas merge at the lower schema. |
| `gauge_mode` | `latest` | Choose `latest`, `sum`, `min` or `max`. |
| `summary_mode` | `reject` | Set `latest` to accept summaries; each push replaces the series. Quantiles cannot be merged. |
| `untyped_mode` | `reject` | Set `latest`, `sum`, `min` or `max` to accept samples without a `TYPE`, exposed as untyped. |
| `ttl` | `0s` | Drop inactive series after this interval. Zero disables expiry. |
| `drop_labels` | `[]` | Strip these labels before series identification. A resulting duplicate rejects the batch. |
| `relabel` | `[]` | Group-level label rewrite rules, applied to every pushed sample. See [relabeling](#relabeling). |
| `freshness` | `{}` | Group-level map of Pushgateway job names to `expected_interval` and optional `grace_period`. See [job freshness](#job-freshness). |

Use `groups.<group>.rules.<metric>` to override aggregation mode, TTL or dropped labels. An explicit empty list overrides inherited `drop_labels`. A rule can also set `max_series` to cap that metric's exported series, counted like the group's `max_series` and no larger than it, so one high-cardinality metric cannot use up the group's quota; a push that would exceed it is rejected with `429` like other quota errors, while updates to existing series are still accepted. Quotas apply at group and global levels. A batch is checked against `max_series` and `max_state_bytes` by its net change after all of its families are staged, so the outcome does not depend on the order of families in the body: a batch that grows one metric while shrinking another is accepted when the total fits. To rate-limit a group, configure both `rate_limit.requests_per_second` and `rate_limit.burst`. See the [advanced example](../examples/p1.yaml).

### Relabeling

`relabel` takes up to 32 rules, applied in order to every sample a group receives on any route. They run after Pushgateway grouping labels are set and before the source identity of `cumulative` mode and `drop_labels`, so they change both which series a sample belongs to and which producer cumulative mode tracks. `__name__` can be read in `source_labels` but never written; `le`, `quantile` and names starting with `__` cannot be targets.

| Action | Fields | Behavior |
| --- | --- | --- |
| `keep` | `source_labels`, `separator`, `regex` | Drops samples whose joined source labels do not match. |
| `drop` | `source_labels`, `separator`, `regex` | Drops samples whose joined source labels match. |
| `replace` | `source_labels`, `separator`, `regex`, `target_label`, `replacement` | When the joined source labels match, sets `target_label` to the expanded `replacement` (default `$1`). An empty result removes the label. |
| `labeldrop` | `regex` | Removes every label whose name matches. |

`separator` defaults to `;` and `regex` to `(.*)`; expressions are anchored at both ends and use Go's linear-time RE2 syntax, up to 1024 bytes. A family whose samples are all dropped is skipped, not stored empty. A reload that changes a group's rules is rejected while any of its metrics holds data, because the stored series were identified under the old rules.

```yaml
groups:
  ci-pipelines:
    token_env: CI_TOKEN
    relabel:
      - action: replace
        source_labels: [pod]
        regex: '(.+)-[a-z0-9]{5}'
        target_label: workload
      - action: labeldrop
        regex: 'tmp_.*'
```

### Job freshness

`freshness` lists Pushgateway job names, the `{job}` of `/pushgateway/{group}/metrics/job/{job}`, that are expected to push on a schedule. Each entry takes `expected_interval` and an optional `grace_period` (default `0s`); a job is stale when more than their sum has passed since its last successful push, or since startup or the reload that added it, if it has not pushed. Only listed jobs are tracked, at most 256 across groups, so producers cannot create per-job state. AccuGate exports `accugate_job_expected_interval_seconds`, `accugate_job_grace_period_seconds`, `accugate_job_stale` and `accugate_job_last_push_timestamp_seconds` with labels `group` and `job_name`; the last of these is absent before a job's first push. See [examples/alerts.yaml](../examples/alerts.yaml) for alerts on them.

```yaml
groups:
  batch-jobs:
    token_env: BATCH_TOKEN
    freshness:
      nightly-report: {expected_interval: 24h, grace_period: 30m}
```

## Aggregation modes

| Mode | Applies to | Behavior |
| --- | --- | --- |
| `delta` | Counters, histograms | Adds each pushed value. Use it for short-lived jobs that push the increments of one run from a fresh registry. |
| `latest` | Counters, histograms, gauges | Keeps the most recent push, like the Pushgateway. |
| `cumulative` | Counters, histograms | Producers push running totals. AccuGate remembers the last total of each source series, meaning its label set before `drop_labels`, and adds the increase. A lower total counts as a restart, so the whole new total is added; a source's first push also counts in full. Use it for long-running producers, or to sum many producers into one series by dropping their identifying label. |
| `sum`, `min`, `max` | Gauges | Combine gauge values in commit order. |

In `cumulative` mode, several sources of one exported series may appear in one batch. Each remembered source costs bytes from the group's `max_state_bytes`; set `ttl` so that sources which stop pushing are forgotten. A forgotten source that pushes again counts its total in full. A family keeps the mode it was first pushed with, and a reload that changes the mode of a family with live data is rejected.

## HTTP endpoints

Supply `Authorization: Bearer <token>` for push, scrape, discovery and reset requests, using the appropriate token. Basic authentication is also accepted with the token as the password and any user name, for clients that only support it.

| Method and path | Authorization | Success |
| --- | --- | --- |
| `POST /api/v1/groups/{group}/push` | Group push token | `204` after committing the whole batch in memory. |
| `DELETE /api/v1/groups/{group}/series?label=value` | Group push token or admin token | `200` with `{"deleted": N}` after removing the series that carry every given label. An empty value matches series without that label. At least one matcher is required. For `cumulative` families, matching sources are forgotten while their past increases stay in the total. |
| `POST /api/v1/groups/{group}/validate` | Group push token | `200` with a JSON forecast of the push, without changing state. See [dry-run validation](#dry-run-validation). |
| `POST /otlp/{group}/v1/metrics` | Group push token | `200` with an empty OTLP response after committing the batch, when `server.otlp_enabled` is set. See [OTLP](#otlp). |
| `PUT` or `POST /pushgateway/{group}/metrics/job/{job}{/label/value}` | Group push token | `200` after committing the batch with the grouping key's labels. |
| `DELETE /pushgateway/{group}/metrics/job/{job}{/label/value}` | Group push token or admin token | `202` after removing the grouping key's series. |
| `GET /metrics/{group}` | Server or group scrape token | `200` with the group's metrics, as delimited protobuf when the scraper prefers it and as text otherwise. |
| `GET /metrics` | Scrape token | `200` with AccuGate runtime and operation metrics, including push outcomes, series and byte usage against limits, and `accugate_group_last_push_timestamp_seconds` per group. Alert on `time() - accugate_group_last_push_timestamp_seconds` to detect jobs that stopped pushing. |
| `GET /api/v1/groups` | Server scrape token or admin token | `200` with every group's `series`, `max_series`, `utilization` (`series / max_series`), `bytes`, `max_bytes` and `last_push` (RFC 3339, absent before the first push) as JSON. |
| `GET /api/v1/groups/{group}` | Server or group scrape token, or admin token | `200` with the same fields for one group plus `metrics`: each metric's `name`, `type`, `mode`, `series`, `bytes`, `sources` (remembered cumulative sources), and `max_series` and `ttl` when set. `?sort=series`, `bytes` or `sources` orders metrics largest first (default `name`) and `?limit=N` keeps the first N; group totals still cover every metric. Series are counted as for quotas, so expired series count until the sweep reclaims them. |
| `GET /service-discovery` | Scrape token | `200` with Prometheus target groups as JSON when enabled. |
| `POST /api/v1/admin/groups/{group}/reset` | Admin token | `204` after removing the group's metrics and retry keys when enabled. |
| `GET /healthz`, `GET /readyz` | Public probes | `200` when the corresponding probe passes. |

Push request bodies use the Prometheus text format (`Content-Type: text/plain; version=0.0.4` or `version=1.0.0`, UTF-8) or length-delimited protobuf (`application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited`), the default of the Go client's push package. Bodies can be sent with `Content-Encoding: gzip`; `server.max_request_bytes` limits both the compressed and the decompressed size. Metric and label names must use the legacy character set unless `limits.name_validation` is `utf8`; then the text format's quoted syntax, `{"http.server.duration","service.name"="api"} 1`, and any UTF-8 protobuf names are accepted. A scrape receives UTF-8 names as is only when it asks for `escaping=allow-utf-8`, as Prometheus 3 does by default; other scrapers receive names escaped as the `escaping` parameter of their `Accept` header requests, with underscores by default. Label names starting with `__` are always rejected. Families without a `TYPE` are untyped and are rejected unless `untyped_mode` is set. Sample timestamps are unsupported. Include the `+Inf` bucket, `_sum` and `_count` in each text histogram, and `_sum` and `_count` with summary quantiles.

Native histograms are accepted through protobuf with integer counts and schemas -4 to 8; custom-bucket and float histograms are rejected. Clients lower the schema when a histogram exceeds its bucket limit, so pushes of one series may differ in schema; AccuGate merges them at the lower schema, which loses resolution but no counts, as Prometheus does. A different zero threshold is a conflict. Populated native buckets count toward `max_histogram_buckets`, and a native histogram counts as one series plus its classic buckets, if any. Prometheus receives native buckets when it scrapes with protobuf, which it requests when native histogram ingestion is enabled; a text scrape carries only the count, sum and classic buckets.

Errors use HTTP status codes and short text messages. Invalid input or policy returns `400`. Missing or invalid credentials return `401` for protected routes. A push to an unknown group also returns `401`, so group names cannot be probed without a credential. An unknown scrape group or a disabled endpoint can return `404`. An oversized body returns `413` and an unsupported format or encoding returns `415`. A conflicting live retry key returns `409`. Rate limits and quota exhaustion return `429` with an `AccuGate-Error-Code` header naming the limit, so clients can tell a rate limit, worth retrying shortly, from a quota that needs data to expire or a configuration change. Full admission, shutdown, a canceled request or a replaced configuration during push processing can return `503` before commit.

| `AccuGate-Error-Code` | Limit |
| --- | --- |
| `rate_limit` | The group's `rate_limit`. |
| `metric_series_limit` | A metric rule's `max_series`. |
| `group_series_limit` | The group's `max_series`. |
| `group_state_bytes_limit` | The group's `max_state_bytes`. |
| `global_series_limit` | `limits.max_series`. |
| `global_state_bytes_limit` | `limits.max_state_bytes`. |
| `idempotency_keys_limit` | `server.max_idempotency_keys`. |

A quota rejection names the first limit the batch would exceed, checked in the order of the table, and is counted in `accugate_quota_rejections_total{group,reason}`. Messages for global limits omit usage, which describes other groups.

### Dry-run validation

`POST /api/v1/groups/{group}/validate` takes the same bodies, headers and token as a push and runs parsing, policy and quota checks against the group's current state without committing anything. An invalid body returns `400` and a batch that would exceed a quota returns `429` with `AccuGate-Error-Code`, as a push would. A valid batch returns:

```json
{"valid": true, "samples": 3, "new_series": 1, "updated_series": 2, "series_delta": 1, "estimated_added_bytes": 96, "warnings": []}
```

`samples` counts input samples, including histogram and summary components. `series_delta` and `estimated_added_bytes` are signed changes in the group's usage. `warnings` reports a group that would reach 90% of its `max_series` or `max_state_bytes`. Validation counts toward rate limits and admission, takes no retry key (`Idempotency-Key` returns `400`), and is counted in `accugate_validate_requests_total{group,result}` rather than push metrics. The forecast reflects state at the moment of the request; a later push can still be rejected if other pushes arrive first. A CI step can gate a deploy on it:

```sh
curl --fail-with-body -H "Authorization: Bearer $CI_TOKEN" \
  -H 'Content-Type: text/plain; version=0.0.4' --data-binary @metrics.prom \
  http://accugate:9091/api/v1/groups/ci-pipelines/validate
```

### OTLP

With `server.otlp_enabled: true`, `POST /otlp/{group}/v1/metrics` accepts an OTLP/HTTP `ExportMetricsServiceRequest` (`Content-Type: application/x-protobuf`, optionally gzip), so an OpenTelemetry SDK or Collector can export to `http://accugate:9091/otlp/<group>` with the group's push token as a bearer header. JSON-encoded OTLP is not accepted. The batch commits atomically like any push and passes through the group's relabel rules, `drop_labels` and quotas.

| OTLP metric | Result | Value after two exports of 5 |
| --- | --- | --- |
| Gauge | Gauge under `gauge_mode`. | `5` with `latest`, `10` with `sum`. |
| Monotonic sum, delta temporality | Counter named with a `_total` suffix. Requires `counter_mode: delta`. | `10`. |
| Monotonic sum, cumulative temporality | Counter named with a `_total` suffix. Requires `counter_mode: cumulative` or `latest`; with `cumulative`, each `service.instance.id` and attribute set is a source. | `5`. |
| Non-monotonic sum, cumulative temporality | Gauge under `gauge_mode`. | `5` with `latest`. |
| Non-monotonic delta sum, histogram, exponential histogram, summary | Rejected with `400`, with the whole batch. | Nothing is stored. |

Resource attributes `service.name` and `service.instance.id` become the `job` and `instance` labels; other resource and scope attributes are dropped, so add them to data points if they identify series. Data point attributes become labels, and must be strings, booleans, integers or doubles. Under `limits.name_validation: legacy`, invalid characters in metric and label names become `_`; under `utf8` names are kept. Units are not appended to names. Timestamps are ignored, data points flagged `NO_RECORDED_VALUE` are skipped, and integer values beyond ±2^53, which a float cannot hold exactly, are rejected. The body size, sample count and label limits apply as for other pushes.

## Pushgateway compatibility

Pushgateway clients can push to a group by using `http://<accugate>/pushgateway/<group>` as the Pushgateway URL. With the Go client:

```go
err := push.New("http://accugate:9091/pushgateway/batch-jobs", "nightly-report").
	Grouping("shard", "1").
	BasicAuth("accugate", os.Getenv("BATCH_TOKEN")).
	Collector(processed).
	Push()
```

The grouping key's labels are set on every pushed sample and replace pushed labels of the same name, before `drop_labels` apply. Values are URL path segments; a label name ending in `@base64` carries a URL-safe base64 value, which clients use for values containing `/` and for empty values. An empty value removes the label. AccuGate also records `push_time_seconds` with the grouping key's labels, minus dropped labels, at each successful push; a body cannot set that metric itself. An `Idempotency-Key` covers the grouping key as well as the body.

These routes differ from the Pushgateway in a few ways:

- `PUT` and `POST` both aggregate according to the group's policies. Neither replaces the metrics a grouping key pushed before; use `latest` modes for Pushgateway-like replacement, and `DELETE` to remove a grouping key.
- `DELETE` removes every series that carries all of the grouping key's labels, including series of longer grouping keys. A label in `drop_labels` is not stored on series, so for a `cumulative` family `DELETE` only forgets the matching sources and keeps the totals they contributed.
- `push_time_seconds` is a gauge of the group; there is no `push_failure_time_seconds`.

Because the grouping key labels become target-independent sample labels, configure the scrape job with `honor_labels: true` if `job` and `instance` from the grouping key must win over the target's labels.

## Retry and reload

Set a positive `server.idempotency_ttl` to enable `Idempotency-Key`. Retry a batch with identical bytes and the same key within its window. A group reset clears its keys; a restart clears them unless [snapshots](#snapshots) are enabled.

Send `SIGHUP` after editing the YAML, or start with `--reload-interval 15s` to reload automatically when the file content changes. Polling compares file contents, so it also detects ConfigMap volume updates. A file that fails to parse is logged once and the previous configuration stays active; if the file returns to the running configuration the failure clears, and a later failure is logged again. Compatible changes preserve live aggregates. Expired series do not count as live data. The service rejects changes that reinterpret live data (a metric's mode, `ttl` or `drop_labels`, or a group's `relabel` rules), remove groups with retained state, or reduce a group, global or metric `max_series` quota below usage. Such a rejection depends on live data, so with `--reload-interval` the same file is retried at each poll and applies once the data expires or is deleted; the rejection is logged once. `SIGHUP` always retries. Every attempt is counted in `accugate_config_reloads_total{result}`, and `accugate_config_last_reload_successful` and `accugate_config_last_reload_success_timestamp_seconds` report the latest outcome. Listener address, `request_timeout`, `server.max_inflight_pushes`, `server.max_concurrent_pushes`, `server.max_concurrent_scrapes` and `storage` are startup settings: a change to them is rejected until a restart and is not retried. Group `max_inflight_pushes` can be reloaded. Token files and TLS files are re-read on every reload and polled with the configuration file, so a renewed certificate, for example from cert-manager, is served to new connections without a restart. Enabling or disabling TLS requires a restart. To pick up new token values in the process environment, restart with the updated environment.

## Snapshots

By default AccuGate keeps state only in RAM. Set `storage.snapshot.path` to save the store and live retry keys to a file at an interval and at shutdown, and restore them at startup.

| YAML key | Default | Behavior |
| --- | --- | --- |
| `storage.snapshot.path` | Unset | Snapshot file. A relative path is resolved against the configuration file's directory. The directory must exist and be writable at startup. |
| `storage.snapshot.interval` | `1m` | Time between periodic writes, at least `1s`. |
| `storage.snapshot.on_shutdown` | `true` | Writes a final snapshot after the listener stops accepting pushes. |

```yaml
storage:
  snapshot:
    path: /var/lib/accugate/state.snapshot
    interval: 30s
```

A snapshot holds aggregates, cumulative sources, TTL deadlines, retry keys with their expiry, job freshness state and each group's last push time. It holds no tokens or configuration. Each write captures the store with brief group read locks, writes a temporary file with mode `0600`, syncs it, renames it over the previous snapshot and syncs the directory, so a crash leaves either the old or the new file. The file starts with a format version and a SHA-256 checksum. At startup, a missing file starts empty. A file that is corrupt, from an unknown format version, larger than four times `limits.max_state_bytes` plus room for retry keys, or inconsistent with the configuration stops startup and is left unchanged for investigation: move it aside to start empty. A snapshot is inconsistent when it holds data for a group that is no longer configured, a metric whose mode, `ttl`, `drop_labels` or group relabel rules changed, or more series than a current quota allows. Series and retry keys that expired while the process was stopped are dropped on restore.

What a restart can lose:

| Event | Lost |
| --- | --- |
| Graceful stop with `on_shutdown: true` | Nothing committed. |
| Crash, `SIGKILL`, OOM kill or node failure | Pushes committed since the last periodic write, up to `interval`. A producer retrying with the same `Idempotency-Key` after the restart is applied again, since its key was not saved either. |
| Lost or deleted snapshot volume | Everything not yet scraped by Prometheus. |

Operating notes:

- Mount a persistent volume at the snapshot's directory, used by one AccuGate process only: two writers overwrite each other's state. The container user needs write access to the directory. Allow room for two files, the current snapshot and the one being written; `accugate_snapshot_bytes` reports the size.
- A failed periodic write, for example on a full disk, keeps the previous file and the service running. Alert when `accugate_snapshot_last_success_timestamp_seconds` falls behind.
- To check a snapshot, copy it to an empty directory and start a second AccuGate with the same configuration, another `server.listen` and `storage.snapshot.path` pointing at the copy, then compare `GET /api/v1/groups` on both.
- If a snapshot cannot be restored, keep it, then either run the configuration and release it was taken with, or move it aside to start empty and accept the loss of unscraped increments.

Writes are reported in `accugate_snapshot_writes_total{result}`, `accugate_snapshot_last_success_timestamp_seconds`, `accugate_snapshot_bytes` and `accugate_snapshot_write_duration_seconds`; a failed write is logged and retried at the next interval while the service keeps running. `accugate_snapshot_restored_series` reports what startup restored. To roll back to a release without snapshots, remove the `storage` block; the file is ignored and can be deleted.

## Discovery

For HTTP discovery, use the address that Prometheus can reach. Configure authorization for both the discovery request and each scrape. The discovery response sets `__metrics_path__` and `accugate_group`.

```yaml
scrape_configs:
  - job_name: accugate
    honor_labels: false
    authorization:
      credentials_file: scrape.token
    http_sd_configs:
      - url: http://127.0.0.1:9091/service-discovery
        authorization:
          credentials_file: scrape.token
```
