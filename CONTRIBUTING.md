# Contributing

Use GitHub issues for reproducible bugs and feature proposals. Include the AccuGate commit, Go version, a minimal metric sample and the behavior you expected. Replace tokens and environment details with placeholders. Use the [security reporting process](SECURITY.md) for vulnerabilities.

## Development checks

Run these commands from the repository root with Go 1.27 or newer.

```sh
gofmt -w cmd internal
go vet ./...
go test -race ./...
go build ./cmd/accugate
```

Changes to metric semantics should include a test for normalization, aggregation or HTTP behavior. The Prometheus integration test runs against a locally installed binary.

```sh
PROMETHEUS_BIN=/path/to/prometheus go test -tags=integration ./internal/server -run TestPrometheusScrape
```

Submit a pull request with a short description of the change and the checks you ran. Include a benchmark workload and results if the change targets performance. Contributions are made under the project's [Apache-2.0 license](LICENSE).
