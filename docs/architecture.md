# Architecture

AccuGate is a single Go process. Producers push a batch to a configured group. Prometheus scrapes that group's current aggregate independently.

```mermaid
flowchart LR
    Producer[Short-lived job] --> API[Push API]
    Client[Pushgateway client] --> PGW[Pushgateway routes]
    OTel[OpenTelemetry exporter] --> OTLP[OTLP route]
    PGW --> Parser
    OTLP --> Parser
    API --> Parser[Parse and validate]
    Parser --> Store[Atomic in-memory store]
    Store --> Scrape[Group scrape endpoint]
    Prometheus -->|scrape| Scrape
    Store -.->|periodic and shutdown| Snapshot[(Snapshot file)]
```

## Ingest and commit

The HTTP server, optionally over TLS with client certificates, verifies one of the group's tokens and admits a push in two stages. While the body is read, the push holds a server-wide slot and one of its group's slots, so a slow producer can exhaust only its own group's share. Once the body is in memory, it waits briefly for one of the work slots that bound concurrent parsing and commits. The parser decodes text, delimited protobuf or OTLP protobuf, sets Pushgateway grouping labels, validates typed samples, applies the group's relabel rules and canonicalizes label sets. A protobuf message can be no longer than the body, so a forged length prefix cannot force a large allocation. Each group has its own lock, so pushes, scrapes and expiry sweeps of different groups do not block each other. Global series, byte and retry-key quotas are reserved under a short separate lock at commit. Only the families and series touched by the batch are staged. Quotas are checked once against the batch's net change, after every family is staged, so the order of families in a body never changes the outcome. If validation or quota checks fail, none of the staged changes are applied. A dry-run validation stages the same batch against a read-locked view of the group, with expired series pruned in copies rather than in place, and reports the forecast without committing.

Each family is aggregated by the mode its group or metric rule selects. `delta` sums pushed values, `latest` replaces them, and `cumulative` keeps the last total of every source series, meaning its label set before `drop_labels`, and adds increases, treating a decrease as a restart. Gauges support replacement, sum, minimum and maximum in commit order. Classic histograms merge only identical bucket schemas; native histograms merge with the same zero threshold, as absolute bucket counts, reducing different schemas to the lower one. The quota counts each exported classic histogram bucket, count and sum, populated native buckets, and remembered cumulative sources.

## Scrape and lifecycle

Each admitted scrape copies the target group's state under that group's read lock. Sorting, encoding and writing the response happen after the lock is released. A separate global scrape limit bounds the number of concurrent copies. TTL, when enabled, hides expired series immediately. A periodic sweep reclaims their quota, visiting only groups where something can have expired. Each group tracks the earliest deadline of its series and cumulative sources separately from that of its retry keys, so a push scans the families it touches for expired series only once that deadline has passed, and each family at most once per push. Series can also be deleted by label matchers, which forgets matching cumulative sources without lowering totals.

Reloads, triggered by `SIGHUP` or by polling the configuration, token and certificate files, validate the new configuration completely before swapping it in. Each TLS handshake reads the current certificate, so rotation needs no restart.

The store and idempotency ledger live in RAM. Deploy one replica. Without snapshots, a rollout recreates the Pod and clears current state; data already ingested by Prometheus follows its backend retention policy.

## Snapshots

When `storage.snapshot.path` is set, a background loop captures the store at an interval, and once more after shutdown has stopped new pushes. A capture holds each group's read lock only while it copies that group, in name order, so pushes to other groups continue; encoding, the checksum and disk I/O happen after the locks are released. The file is written to a temporary file, synced, renamed over the previous snapshot and the directory synced, so readers only see complete files. Writes are serialized, so an older capture never replaces a newer one.

Startup reads the file before the listener opens. The payload is checked against its size limit, format version and SHA-256 checksum, then rebuilt into new groups that are validated as a whole: groups must exist, each family's mode, TTL, dropped labels and relabel rules must match a fingerprint recorded in the snapshot, values must match their types, and quotas must hold. Only then are the groups swapped in, so a bad file is never partly applied. Expired series and retry keys are dropped during the rebuild.

| Event | State after restart |
| --- | --- |
| Graceful stop, `on_shutdown: true` | Every acknowledged push and live retry key. |
| Crash or kill | The last periodic snapshot: up to `interval` of acknowledged pushes and their retry keys are lost, and a retry of a lost push is applied again. |
| Corrupt or incompatible file | Startup fails without changing the file. |
| No snapshot configured | Empty, as before. |

## Scope and non-goals

**OTLP support is limited to gauges and sums.** The OTLP route decodes `ExportMetricsServiceRequest` with `protowire`, which the module already uses, rather than the generated OpenTelemetry packages and their dependencies. OTLP histograms carry their bounds per data point, and exponential histograms differ from native histograms in zero-bucket and scale handling, so neither maps onto the existing merge rules without loss. JSON-encoded OTLP and gRPC are not supported.

**No built-in web UI.** The status API (`GET /api/v1/groups/{group}?sort=series&limit=10`), the usage gauges and the job freshness metrics answer which metric uses most series, which group is near its limit and which job stopped pushing; the [example dashboard](../examples/grafana/accugate.json) shows them. A UI would add authentication paths and static assets to maintain for little extra.

**One replica.** Two replicas cannot share state safely: a client that retries against the other replica after a lost response is counted twice, because the retry key lives in the first; two active replicas split each counter; and two writers to one snapshot overwrite each other. Run one AccuGate per set of groups to spread load, and use snapshots to shorten recovery.

**Snapshots, not a write-ahead log.** A log synced before each `204` would remove the crash loss window, at the cost of a disk sync on every push and a replay order for pushes, deletes, resets, expiry and reloads. A snapshot costs time proportional to the state, not to the push rate, so a short `interval` narrows the window instead; see the [snapshot benchmarks](../benchmarks/README.md#store-micro-benchmarks).

## Package layout

| Package | Responsibility |
| --- | --- |
| `cmd/accugate` | Validate command-line configuration, start the server, and handle reload and shutdown. |
| `internal/config` | Decode strict YAML, resolve policy, and load token sets and TLS material. |
| `internal/metrics` | Parse, relabel, normalize and encode Prometheus text and protobuf, including native histograms, and decode OTLP. |
| `internal/store` | Commit aggregates and retry keys, enforce quotas, track job freshness, copy live state, and capture and restore snapshots. |
| `internal/server` | HTTP routing, authorization, admission and configuration reload coordination. |
| `internal/telemetry` | Operational metrics. |

See [configuration and API](configuration.md) for the client contract and [benchmark results](../benchmarks/README.md) for measured local workloads.
