# Architecture

AccuGate is a single Go process. Producers push a batch to a configured group. Prometheus scrapes that group's current aggregate independently.

```mermaid
flowchart LR
    Producer[Short-lived job] --> API[Push API]
    Client[Pushgateway client] --> PGW[Pushgateway routes]
    PGW --> Parser
    API --> Parser[Parse and validate]
    Parser --> Store[Atomic in-memory store]
    Store --> Scrape[Group scrape endpoint]
    Prometheus -->|scrape| Scrape
```

## Ingest and commit

The HTTP server, optionally over TLS with client certificates, verifies one of the group's tokens and admits a push in two stages. While the body is read, the push holds a server-wide slot and one of its group's slots, so a slow producer can exhaust only its own group's share. Once the body is in memory, it waits briefly for one of the work slots that bound concurrent parsing and commits. The parser decodes text or delimited protobuf, sets Pushgateway grouping labels, validates typed samples and canonicalizes label sets. A protobuf message can be no longer than the body, so a forged length prefix cannot force a large allocation. Each group has its own lock, so pushes, scrapes and expiry sweeps of different groups do not block each other. Global series, byte and retry-key quotas are reserved under a short separate lock at commit. Only the families and series touched by the batch are staged. If validation or quota checks fail, none of the staged changes are applied.

Each family is aggregated by the mode its group or metric rule selects. `delta` sums pushed values, `latest` replaces them, and `cumulative` keeps the last total of every source series, meaning its label set before `drop_labels`, and adds increases, treating a decrease as a restart. Gauges support replacement, sum, minimum and maximum in commit order. Classic histograms merge only identical bucket schemas; native histograms merge with the same zero threshold, as absolute bucket counts, reducing different schemas to the lower one. The quota counts each exported classic histogram bucket, count and sum, populated native buckets, and remembered cumulative sources.

## Scrape and lifecycle

Each admitted scrape copies the target group's state under that group's read lock. Sorting, encoding and writing the response happen after the lock is released. A separate global scrape limit bounds the number of concurrent copies. TTL, when enabled, hides expired series immediately. A periodic sweep reclaims their quota, visiting only groups where something can have expired, and a push reclaims expired series of the families it touches. Series can also be deleted by label matchers, which forgets matching cumulative sources without lowering totals.

Reloads, triggered by `SIGHUP` or by polling the configuration, token and certificate files, validate the new configuration completely before swapping it in. Each TLS handshake reads the current certificate, so rotation needs no restart.

The store and idempotency ledger live in RAM and have process-local lifetimes. Deploy one replica. A rollout recreates the Pod and clears current state. Data already ingested by Prometheus follows its backend retention policy.

## Package layout

| Package | Responsibility |
| --- | --- |
| `cmd/accugate` | Validate command-line configuration, start the server, and handle reload and shutdown. |
| `internal/config` | Decode strict YAML, resolve policy, and load token sets and TLS material. |
| `internal/metrics` | Parse, normalize and encode Prometheus text and protobuf, including native histograms. |
| `internal/store` | Commit aggregates and retry keys, enforce quotas and copy live state. |
| `internal/server` | HTTP routing, authorization, admission and configuration reload coordination. |
| `internal/telemetry` | Operational metrics. |

See [configuration and API](configuration.md) for the client contract and [benchmark results](../benchmarks/README.md) for measured local workloads.
