# Architecture

AccuGate is a single Go process. Producers push a batch to a configured group. Prometheus scrapes that group's current aggregate independently.

```mermaid
flowchart LR
    Producer[Short-lived job] --> API[Push API]
    API --> Parser[Parse and validate]
    Parser --> Store[Atomic in-memory store]
    Store --> Scrape[Group scrape endpoint]
    Prometheus -->|scrape| Scrape
```

## Ingest and commit

The HTTP server verifies the group token and admits a push in two stages. While the body is read, the push holds a server-wide slot and one of its group's slots, so a slow producer can exhaust only its own group's share. Once the body is in memory, it waits briefly for one of the work slots that bound concurrent parsing and commits. The parser validates typed samples and canonicalizes label sets. Each group has its own lock, so pushes, scrapes and expiry sweeps of different groups do not block each other. Global series, byte and retry-key quotas are reserved under a short separate lock at commit. Only the families and series touched by the batch are staged. If validation or quota checks fail, none of the staged changes are applied.

Counter-enabled groups sum per-run deltas. Gauges support replacement, sum, minimum and maximum in commit order. Classic histogram mode sums counts and values for identical bucket schemas. The quota counts each exported histogram bucket, count and sum.

## Scrape and lifecycle

Each admitted scrape copies the target group's state under that group's read lock. Sorting, encoding and writing the response happen after the lock is released. A separate global scrape limit bounds the number of concurrent copies. TTL, when enabled, hides expired series immediately. A periodic sweep reclaims their quota, visiting only groups where something can have expired, and a push reclaims expired series of the families it touches.

The store and idempotency ledger live in RAM and have process-local lifetimes. Deploy one replica. A rollout recreates the Pod and clears current state. Data already ingested by Prometheus follows its backend retention policy.

## Package layout

| Package | Responsibility |
| --- | --- |
| `cmd/accugate` | Validate command-line configuration, start the server, and handle reload and shutdown. |
| `internal/config` | Decode strict YAML, resolve policy and validate environment credentials. |
| `internal/metrics` | Parse, normalize and encode Prometheus text. |
| `internal/store` | Commit aggregates and retry keys, enforce quotas and copy live state. |
| `internal/server` | HTTP routing, authorization, admission and configuration reload coordination. |
| `internal/telemetry` | Operational metrics. |

See [configuration and API](configuration.md) for the client contract and [benchmark results](../benchmarks/README.md) for measured local workloads.
