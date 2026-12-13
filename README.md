# AccuGate

AccuGate is an in-memory Prometheus metrics gateway for short-lived jobs such as Kubernetes CronJobs and CI pipelines. Unlike the Pushgateway, it aggregates what producers push: counters and histograms, classic or native, as deltas, latest values or running totals per source; gauges as latest, sum, minimum or maximum; plus summaries and untyped metrics. It exposes a scrape endpoint per group, accepts Pushgateway client libraries, and commits each accepted push as one batch.

## Quick start

Use Go 1.27 or newer and `curl`.

```sh
git clone https://github.com/ducthangqd1998/AccuGate.git
cd AccuGate
export BATCH_TOKEN=local-batch-demo-token CI_TOKEN=local-ci-demo-token SCRAPE_TOKEN=local-read-demo-token
go run ./cmd/accugate --check-config --config examples/accugate.yaml
go run ./cmd/accugate --config examples/accugate.yaml
```

In another terminal, send a delta and read the accumulated value.

```sh
export BATCH_TOKEN=local-batch-demo-token SCRAPE_TOKEN=local-read-demo-token
sh examples/push-once.sh 5
curl --fail-with-body -H "Authorization: Bearer $SCRAPE_TOKEN" \
  http://127.0.0.1:9091/metrics/batch-jobs
```

Push the Prometheus text format with explicit `TYPE` declarations, or delimited protobuf, optionally gzip-compressed. Pushgateway client libraries can push to `/pushgateway/<group>`; see [Pushgateway compatibility](docs/configuration.md#pushgateway-compatibility). OpenTelemetry exporters can push OTLP/HTTP protobuf to `/otlp/<group>` when `server.otlp_enabled` is set; see [OTLP](docs/configuration.md#otlp). Use a fresh producer registry per job run to send the run's increments as deltas. Self-metrics are at `/metrics` and require the scrape token. Health and readiness are at `/healthz` and `/readyz`.

For local Prometheus, save the scraper credential in the example credentials file, then check and load the configuration.

```sh
(umask 077; printf '%s' 'local-read-demo-token' > examples/scrape.token)
promtool check config examples/prometheus.yaml
prometheus --config.file=examples/prometheus.yaml
```

The static targets attach `accugate_group` so metrics with the same name remain separate between groups.

Install the CLI separately with Go.

```sh
go install github.com/ducthangqd1998/AccuGate/cmd/accugate@latest
```

## Configuration

Groups have separate push tokens. A dedicated scrape token grants read access to all groups and self-metrics. Tokens must be at least 16 characters; generate production tokens with `openssl rand -hex 32`. Use [examples/accugate.yaml](examples/accugate.yaml) for counters and gauges or [examples/p1.yaml](examples/p1.yaml) for histogram aggregation, rate limiting, retries and group reset. See the [configuration and API reference](docs/configuration.md) for defaults and error behavior.

```sh
accugate --check-config --config accugate.yaml
```

`--check-config` validates startup settings and the referenced environment credentials without opening a listening socket or touching the snapshot file. A valid configuration exits with status `0`. Errors exit with a nonzero status.

To check a payload in CI before a job pushes it, send it to the validate endpoint with the push token. It runs the same parsing, policy and quota checks as a push without storing anything, and reports the series the push would add or update:

```sh
curl --fail-with-body -H "Authorization: Bearer $BATCH_TOKEN" \
  -H 'Content-Type: text/plain; version=0.0.4' --data-binary @metrics.prom \
  http://127.0.0.1:9091/api/v1/groups/batch-jobs/validate
```

See [dry-run validation](docs/configuration.md#dry-run-validation) for the response.

## Restart and retry behavior

A `204` response means the batch was committed to RAM. By default AccuGate starts with empty metric and retry state after every restart. Previously scraped samples remain in Prometheus according to its retention policy. Increments still waiting to be scraped can be lost.

A timeout or lost response can occur after commit. To retry safely within a configured window, resend the exact same payload with the same `Idempotency-Key`.

To keep state across restarts, set `storage.snapshot.path` on a persistent volume. AccuGate then saves its state, including cumulative totals, TTL deadlines and live retry keys, every `interval` and at shutdown, and restores it at startup. A crash loses at most the pushes since the last write. See [snapshots](docs/configuration.md#snapshots).

```yaml
storage:
  snapshot:
    path: /var/lib/accugate/state.snapshot
    interval: 30s
```

## Monitoring

[examples/alerts.yaml](examples/alerts.yaml) has alerting rules for a gateway that is down, stale jobs, groups near their limits, quota rejections and failed reloads, tested by [examples/alerts_test.yaml](examples/alerts_test.yaml). [examples/grafana/accugate.json](examples/grafana/accugate.json) is a Grafana dashboard. Both expect AccuGate's own metrics to be scraped by a job named `accugate`, as in [examples/prometheus.yaml](examples/prometheus.yaml).

## Container and Helm

Release images are published to `ghcr.io/ducthangqd1998/accugate` for `linux/amd64` and `linux/arm64`, tagged `vX.Y.Z`, `X.Y.Z` and `latest`. To build one locally:

```sh
docker build -t accugate:dev .
```

The Helm chart is maintained in [ducthangqd1998/charts](https://github.com/ducthangqd1998/charts/tree/master/charts/accugate). It runs a single replica with the `Recreate` strategy, mounts the configuration at `/etc/accugate/config`, reloads compatible changes in place and reads tokens from an existing Secret. It does not mount a volume for snapshots yet.

```sh
helm repo add thangmai-charts https://ducthangqd1998.github.io/charts
helm install accugate thangmai-charts/accugate --set existingSecret=accugate-tokens
```

## Development

```sh
go vet ./...
go test -race ./...
PROMETHEUS_BIN=/path/to/prometheus go test -tags=integration ./internal/server -run TestPrometheusScrape
go test -run '^$' -fuzz '^FuzzParseProtobuf$' -fuzztime 30s ./internal/metrics
```

The integration test starts a real Prometheus (CI pins 3.16.0 by checksum) and checks static and discovered targets, classic and native histograms, and a Pushgateway-route push.

See the [architecture](docs/architecture.md), [benchmark results](benchmarks/README.md) and [contribution guide](CONTRIBUTING.md).

## License

AccuGate is licensed under [Apache-2.0](LICENSE).
