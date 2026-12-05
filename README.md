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

Push the Prometheus text format with explicit `TYPE` declarations, or delimited protobuf, optionally gzip-compressed. Pushgateway client libraries can push to `/pushgateway/<group>`; see [Pushgateway compatibility](docs/configuration.md#pushgateway-compatibility). Use a fresh producer registry per job run to send the run's increments as deltas. Self-metrics are at `/metrics` and require the scrape token. Health and readiness are at `/healthz` and `/readyz`.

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

`--check-config` validates startup settings and the referenced environment credentials without opening a listening socket. A valid configuration exits with status `0`. Errors exit with a nonzero status.

## Restart and retry behavior

A `204` response means the batch was committed to RAM. AccuGate starts with empty metric and retry state after every restart. Previously scraped samples remain in Prometheus according to its retention policy. Increments still waiting to be scraped can be lost.

A timeout or lost response can occur after commit. To retry safely within a configured window, resend the exact same payload with the same `Idempotency-Key`.

## Container and Helm

```sh
docker build -t accugate:dev .
helm lint deploy/helm/accugate
helm template accugate deploy/helm/accugate
```

Set `image.repository` and `image.tag` to an image available to your nodes. Use a release name starting with a lowercase letter and containing only lowercase letters, digits and hyphens. Set `existingSecret` to a Secret in the release namespace containing the environment variables named in the chart configuration. With empty `config.groups`, the chart creates a default group and expects `BATCH_TOKEN` and `SCRAPE_TOKEN`. Custom groups replace the default group.

The gateway checks the mounted configuration every `reloadInterval` (default `15s`) and applies compatible changes in place, after the kubelet has synced the ConfigMap. Changing `request_timeout`, the concurrency limits, TLS enablement or the image rolls the one-replica Deployment, which recreates the Pod and starts with an empty store. Tokens read from environment variables change only on a restart. To rotate tokens in place, set `existingSecretMountPath: /etc/accugate/secrets` and use `token_file: /etc/accugate/secrets/<key>` in the configuration.

Other chart options:

- `tls.enabled` and `tls.secretName` serve HTTPS from a `kubernetes.io/tls` Secret, such as one issued by cert-manager; renewed certificates are picked up without a restart. `tls.clientAuth` enables client certificate verification against the Secret's `ca.crt`. Otherwise, use a trusted TLS ingress or network boundary for access to the service.
- `serviceMonitor.enabled` creates a Prometheus Operator ServiceMonitor with one endpoint per group, labeled with `accugate_group`, and one for AccuGate's own metrics, authorized with the scrape token from `existingSecret`.
- `networkPolicy.enabled` restricts ingress to the peers in `networkPolicy.from`.
- `memoryLimitRatio` (default `0.9`) sets the Go memory limit relative to `resources.limits.memory`.
- `serviceAccount`, `podAnnotations`, `podLabels`, `priorityClassName`, `nodeSelector`, `tolerations`, `affinity` and `service` customize the workload.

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
