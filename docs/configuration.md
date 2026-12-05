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

Use `groups.<group>.rules.<metric>` to override aggregation mode, TTL or dropped labels. An explicit empty list overrides inherited `drop_labels`. A rule can also set `max_series` to cap that metric's exported series, counted like the group's `max_series` and no larger than it, so one high-cardinality metric cannot use up the group's quota; a push that would exceed it is rejected with `429` like other quota errors, while updates to existing series are still accepted. Quotas apply at group and global levels. To rate-limit a group, configure both `rate_limit.requests_per_second` and `rate_limit.burst`. See the [advanced example](../examples/p1.yaml).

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
| `PUT` or `POST /pushgateway/{group}/metrics/job/{job}{/label/value}` | Group push token | `200` after committing the batch with the grouping key's labels. |
| `DELETE /pushgateway/{group}/metrics/job/{job}{/label/value}` | Group push token or admin token | `202` after removing the grouping key's series. |
| `GET /metrics/{group}` | Server or group scrape token | `200` with the group's metrics, as delimited protobuf when the scraper prefers it and as text otherwise. |
| `GET /metrics` | Scrape token | `200` with AccuGate runtime and operation metrics, including push outcomes, series and byte usage against limits, and `accugate_group_last_push_timestamp_seconds` per group. Alert on `time() - accugate_group_last_push_timestamp_seconds` to detect jobs that stopped pushing. |
| `GET /api/v1/groups` | Server scrape token or admin token | `200` with every group's `series`, `max_series`, `bytes`, `max_bytes` and `last_push` (RFC 3339, absent before the first push) as JSON. |
| `GET /api/v1/groups/{group}` | Server or group scrape token, or admin token | `200` with the same fields for one group plus `metrics`: each metric's `name`, `type`, `mode` and `series`. Series are counted as for quotas, so expired series count until the sweep reclaims them. |
| `GET /service-discovery` | Scrape token | `200` with Prometheus target groups as JSON when enabled. |
| `POST /api/v1/admin/groups/{group}/reset` | Admin token | `204` after removing the group's metrics and retry keys when enabled. |
| `GET /healthz`, `GET /readyz` | Public probes | `200` when the corresponding probe passes. |

Push request bodies use the Prometheus text format (`Content-Type: text/plain; version=0.0.4` or `version=1.0.0`, UTF-8) or length-delimited protobuf (`application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited`), the default of the Go client's push package. Bodies can be sent with `Content-Encoding: gzip`; `server.max_request_bytes` limits both the compressed and the decompressed size. Metric and label names must use the legacy character set unless `limits.name_validation` is `utf8`; then the text format's quoted syntax, `{"http.server.duration","service.name"="api"} 1`, and any UTF-8 protobuf names are accepted. A scrape receives UTF-8 names as is only when it asks for `escaping=allow-utf-8`, as Prometheus 3 does by default; other scrapers receive names escaped as the `escaping` parameter of their `Accept` header requests, with underscores by default. Label names starting with `__` are always rejected. Families without a `TYPE` are untyped and are rejected unless `untyped_mode` is set. Sample timestamps are unsupported. Include the `+Inf` bucket, `_sum` and `_count` in each text histogram, and `_sum` and `_count` with summary quantiles.

Native histograms are accepted through protobuf with integer counts and schemas -4 to 8; custom-bucket and float histograms are rejected. Clients lower the schema when a histogram exceeds its bucket limit, so pushes of one series may differ in schema; AccuGate merges them at the lower schema, which loses resolution but no counts, as Prometheus does. A different zero threshold is a conflict. Populated native buckets count toward `max_histogram_buckets`, and a native histogram counts as one series plus its classic buckets, if any. Prometheus receives native buckets when it scrapes with protobuf, which it requests when native histogram ingestion is enabled; a text scrape carries only the count, sum and classic buckets.

Errors use HTTP status codes and short text messages. Invalid input or policy returns `400`. Missing or invalid credentials return `401` for protected routes. A push to an unknown group also returns `401`, so group names cannot be probed without a credential. An unknown scrape group or a disabled endpoint can return `404`. An oversized body returns `413` and an unsupported format or encoding returns `415`. A conflicting live retry key returns `409`. Rate limits and quota exhaustion return `429`. Full admission, shutdown, a canceled request or a replaced configuration during push processing can return `503` before commit.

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

## Retry, reload and discovery

Set a positive `server.idempotency_ttl` to enable `Idempotency-Key`. Retry a batch with identical bytes and the same key within its window. A group reset or process restart clears its keys.

Send `SIGHUP` after editing the YAML, or start with `--reload-interval 15s` to reload automatically when the file content changes. Polling compares file contents, so it also detects ConfigMap volume updates. A rejected file is logged once and the previous configuration stays active. Compatible changes preserve live aggregates. Expired series do not count as live data. The service rejects changes that reinterpret live data, remove groups with retained state or reduce quotas below usage. Listener address, `request_timeout`, `server.max_inflight_pushes`, `server.max_concurrent_pushes` and `server.max_concurrent_scrapes` are startup settings. Group `max_inflight_pushes` can be reloaded. Token files and TLS files are re-read on every reload and polled with the configuration file, so a renewed certificate, for example from cert-manager, is served to new connections without a restart. Enabling or disabling TLS requires a restart. To pick up new token values in the process environment, restart with the updated environment.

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
