# Contributing

Use GitHub issues for reproducible bugs and feature proposals. Include the AccuGate commit, Go version, a minimal metric sample and the behavior you expected. Replace tokens and environment details with placeholders. Use the [security reporting process](SECURITY.md) for vulnerabilities.

## Development checks

Run these commands from the repository root with Go 1.27 or newer.

```sh
gofmt -w cmd internal
go vet ./...
golangci-lint run ./...
go test -race ./...
go build ./cmd/accugate
```

CI also runs `golangci-lint` v2.15.0 with [.golangci.yml](.golangci.yml) and `govulncheck`. A `//nolint` directive must name the linter and give a reason.

Changes to metric semantics should include a test for normalization, aggregation or HTTP behavior. The Prometheus integration test runs against a locally installed binary; CI runs it with a pinned release and also fuzzes the parsers.

```sh
PROMETHEUS_BIN=/path/to/prometheus go test -tags=integration ./internal/server -run TestPrometheusScrape
```

Submit a pull request with a short description of the change and the checks you ran. Include a benchmark workload and results if the change targets performance. Contributions are made under the project's [Apache-2.0 license](LICENSE).

## Releases

1. Rename `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md) to `## [X.Y.Z] - YYYY-MM-DD`, add a new empty `Unreleased` section and merge the change.
2. Tag the merge commit `vX.Y.Z` and push the tag.

The release workflow fails before publishing anything if the changelog has no section for the tag. It then runs the tests and publishes `linux` and `darwin` binaries for `amd64` and `arm64` with `sha256sums.txt`, the `ghcr.io/<owner>/accugate:vX.Y.Z` image for `linux/amd64` and `linux/arm64` with provenance and an SBOM. The Helm chart is maintained in [ducthangqd1998/charts](https://github.com/ducthangqd1998/charts/tree/master/charts/accugate); bump its `appVersion` and `image.tag` there after a release. A tag with a suffix such as `v1.2.0-rc.1` creates a prerelease.
