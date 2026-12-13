# Local push and scrape benchmark

Run with Docker and k6. Build the image once and start a fresh container for each case so the series count and measured RSS describe that case.

```sh
docker build -t accugate:dev .
export BATCH_TOKEN=bench-batch-token CI_TOKEN=bench-ci-job-token SCRAPE_TOKEN=bench-read-token
accugate_container=$(docker run --detach --rm --cpus 2 --memory 512m --memory-swap 512m \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1::9091 -e BATCH_TOKEN -e CI_TOKEN -e SCRAPE_TOKEN \
  --mount "type=bind,src=$PWD/benchmarks/accugate.yaml,dst=/etc/accugate/accugate.yaml,readonly" \
  accugate:dev)
export ACCUGATE_URL="http://$(docker port "$accugate_container" 9091/tcp)"
curl --fail --retry 10 --retry-connrefused "$ACCUGATE_URL/readyz"
MODE=mixed RPS=500 DURATION=12s k6 run benchmarks/load.js
docker stop "$accugate_container"
```

Each push contains 100 counter samples with a `team` label and a numeric `slot` label. `MODE=hot` updates the same 100 series. `MODE=cardinality` cycles through batches with up to 40,000 series in the pushed and scraped group. `MODE=mixed` seeds 40,000 series in a separate scrape group and pushes the same 100 hot series throughout the run. Change `BATCHES` to change the cardinality of the large group. One k6 worker requests a group scrape and process metrics, then waits one second.

## Current measurements

Measured on 2026-12-05 at commit `571fee2`, with per-group locks, two-stage push admission and the default group `max_inflight_pushes` of 4. The host was an Apple M1 Pro running Docker Desktop with k6 1.7.1, and the gateway ran as a native `linux/arm64` container limited to 2 vCPU and 512 MiB with swap disabled. Each row is one 12-second case with an independently started container.

| Case | Offered pushes/s | Accepted samples/s | Push p99 | Scrape p99 | Peak sampled RSS | Rejected pushes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hot | 500 | 49,594 | 6.01 ms | 10.46 ms | 17.7 MiB | 0 / 5,990 |
| Cardinality | 500 | 47,460 | 7.76 ms | 72.70 ms | 56.0 MiB | 3 / 6,001 |
| Mixed | 250 | 23,001 | 6.09 ms | 71.90 ms | 70.9 MiB | 0 / 3,001 |
| Mixed | 500 | 46,299 | 5.45 ms | 57.82 ms | 57.0 MiB | 0 / 6,001 |

All group scrapes returned HTTP 200. Push p99 stayed below 8 ms. Scrapes of the 40,000-series groups were faster than in the earlier runs below, and rejections during the cardinality and mixed cases fell from 26 and 4 to 3 and 0. Docker Desktop runs containers in a virtual machine and the host differs from the earlier one, so compare the two tables for direction rather than exact ratios. The higher hot-case latencies include that virtualization overhead.

## Earlier measurements

These runs predate per-group store locks and two-stage push admission. They were measured on Linux amd64 with an Intel Core i7-9700 host, Go 1.27.4 and k6 2.2.0. The gateway ran in a container limited to 2 vCPU and 512 MiB with swap disabled. Each row is one 12-second case with an independently started container.

| Case | Offered pushes/s | Accepted samples/s | Push p99 | Scrape p99 | Peak sampled RSS | Rejected pushes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hot | 500 | 49,799 | 3.60 ms | 1.17 ms | 15.1 MiB | 0 / 6,001 |
| Cardinality | 500 | 46,572 | 8.30 ms | 122.95 ms | 50.0 MiB | 26 / 6,001 |
| Mixed | 250 | 22,972 | 7.79 ms | 147.25 ms | 60.7 MiB | 4 / 3,001 |
| Mixed | 500 | 46,410 | 5.06 ms | 83.21 ms | 47.1 MiB | 0 / 6,001 |

Accepted rates are the k6 summary rates across the run, including overhead outside the scheduled push interval. RSS was sampled from `process_resident_memory_bytes` on each scrape iteration. All group scrapes returned HTTP 200. The gzip-compressed Docker image export was 3.9 MiB.

These short runs establish an initial reference. Push p99 was below 20 ms for these payloads, with some rejections during the cardinality and mixed cases. The 40,000-series scrapes were materially more expensive than the 100-series case. Use longer runs and the intended producer labels and scrape concurrency to validate capacity before raising admission limits.

## P1 scalar regression check

The P1 binary ran the same mixed case with the original scalar configuration and resource limits. At 500 offered pushes/s it accepted 45,743 samples/s, with push p99 of 4.62 ms, scrape p99 of 83.38 ms and 51.9 MiB peak sampled RSS. There were 11 rejected pushes out of 6,001 and all scrapes returned HTTP 200. This checks the scalar path with optional P1 features disabled. Histogram-heavy deployments still need a representative capacity test.

## Cross-group isolation check

A separate in-process check (Go `httptest`, Apple Silicon, no container limits) seeded one group with 40,000 counter series, scraped it continuously from two workers, and pushed 100-sample batches to a second group for three seconds. Across three runs, push p99 to the second group fell from 2.2–2.3 ms with the single store lock to about 0.41 ms with per-group locks, and completed pushes rose from about 17,000 to 22,000, with p50 unchanged at about 110 µs.

## Store micro-benchmarks

These measure the store alone, without HTTP. `BenchmarkSingleUpdateTTL` pushes one update to one series of a family seeded with 100, 10,000 or 40,000 series: with TTL off, with a one-hour TTL and nothing due, and with an expiry deadline due on every push. `BenchmarkSnapshot` captures and writes a 40,000-series group, then reads and restores it.

```sh
go test -run '^$' -bench '^BenchmarkSingleUpdateTTL$' -benchmem -count=5 ./internal/store
go test -run '^$' -bench '^BenchmarkSnapshot$' -benchmem -count=3 ./internal/store
go test -run '^$' -bench '^BenchmarkParseOTLP$' -benchmem -count=3 ./internal/metrics
```

Measured on 2026-12-13 on an Apple M1 Pro with Go 1.27.4, median of five runs, for a family of 40,000 series:

| Family | TTL off | TTL 1h, nothing due | Expiry due |
| --- | ---: | ---: | ---: |
| Gauge, `latest` | 2–3 µs | 2–3 µs | 3 ms |
| Classic histogram, `delta` | 4 µs | 4 µs | 2 ms |
| Counter, `cumulative`, two sources per series | 4 µs | 3 µs | 36 ms |

A push with TTL costs the same as without until something in the group can have expired; then it scans each family it touches once, which is proportional to the family's size. The periodic sweep usually reclaims expired series first.

| Snapshot of 40,000 series | File size | Group lock held | Write | Restore |
| --- | ---: | ---: | ---: | ---: |
| Gauges | 2.0 MiB | 8–12 ms | 60 ms | 70–110 ms |
| Cumulative counters, 80,000 sources | 5.1 MiB | 40–70 ms | 140–180 ms | 150–170 ms |

Write time includes syncing the file and its directory. Pushes to the group being captured wait for its lock; other groups do not. `BenchmarkParseOTLP` parses 100 gauge points with eight attributes each in about 1 ms, against about 2 ms for the same samples in the text format.

To load-test the TTL push path over HTTP, mount [accugate-ttl.yaml](accugate-ttl.yaml) instead of `accugate.yaml` in the [load procedure](#local-push-and-scrape-benchmark); it sets `ttl: 1h` on every series.
