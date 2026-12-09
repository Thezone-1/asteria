# Phase 2 design (draft v0.1)

Status: draft, 2026-12-10. Implemented as v0.1 the same day; see README for usage. Phase 2 was compressed at the owner's request so v0.1 can be tested on
real public data. The open questions from PROBLEM.md §8 got the defaults below. Each one can be
revisited; none is hard to reverse at this size.

## Decisions taken for v0.1

| Open question | v0.1 default | Why |
|---|---|---|
| Target user | Downstream user or broker side-car: one binary that consumes a Kafka topic or files and emits decisions | Works without privileged access; same engine can sit inside a broker later |
| BOOM | Complement, not compete. No archive, no web UI, no ML training | BOOM owns "Rust broker". Our gap is delivery guarantees, replay and latency visibility |
| Wedge | "Young fast riser" on ZTF now (Rubin-format ready): a rare, fast-rising, extragalactic transient, with guaranteed delivery | ZTF is the only real public bulk data today |
| Crate name | package `asteria-stream`, library `asteria`, binary `asteria` | `asteria` is taken on crates.io |
| Rubin endpoint | Not used yet. Rubin wire format is supported and unit-tested | Credentials go to brokers |
| GPL schemas | Never vendored. Rubin schemas come from the schema registry at runtime | Keeps the repo Apache-2.0 clean |

## Shape

```
          +-----------+   bounded    +-------------------+   bounded   +-------------+
 Kafka -->|  source   |--- queue --->| N decode + eval   |--- queue -->| sink stage  |--> Kafka / webhook / JSONL
 files -->| (register |              | workers           |             | (retry, DLQ)|
          |  position)|              | (survey adapters, |             +------+------+
          +-----+-----+              |  features, xmatch,|                    |
                ^                    |  filter exprs)    |                    | ack(position)
                |                    +-------------------+                    v
                +------------------ commit watermark <------------- offset tracker
```

- **Positions.** Every message gets a position (Kafka topic/partition/offset, or file/entry index)
  that the tracker registers *before* processing. A position is acked only after every decision for
  that alert reached every sink, or the DLQ. The committed offset is the end of the longest acked
  prefix per partition. Out-of-order completion is safe and Kafka offset gaps are handled.
- **Delivery semantics.** At-least-once from source to sinks. Every decision carries a deterministic
  id `"<filter>:<survey>:<alert_id>"`. Kafka sink uses it as the message key with an idempotent producer;
  webhook sends it as `Idempotency-Key`. Consumers dedupe on it. Exactly-once (Kafka transactions)
  is v0.2.
- **No silent loss.** Undecodable payloads and deliveries that fail past the retry budget go to a
  durable JSONL dead-letter file with the reason, then the position is acked. Counters exist for
  each path.
- **Back-pressure.** Bounded queues between stages. A slow sink fills the queues, which stops the
  source. Sink retries are capped by a time budget (default 120 s), below Kafka's
  `max.poll.interval.ms` (set to 600 s), so a dead sink means DLQ, not a rebalance storm.
- **Replay / backfill.** File source reads ZTF nightly `.tar.gz` archives as a stream (no
  extraction), plain `.tar`, single `.avro` files, or directories, with an optional rate limit and a
  resumable checkpoint. `asteria produce` replays files into a Kafka topic at a set rate to simulate
  a live stream.
- **Decoding.** Auto-detects Avro container files (ZTF: one container per message) and the
  Confluent wire format (Rubin: magic byte + schema id, schema fetched from the registry and cached).
  Survey adapters map ZTF and Rubin into one alert model and keep the raw record for field access.
- **Filters.** A small expression language, compiled once at start-up:
  `positive && reliability >= 0.8 && ndet >= 2 && rise_rate > 0.3 && !xmatch.stars`.
  Missing values compare as false. Fields: normalized alert fields, light-curve features computed
  from the alert's own history, galactic latitude, cross-match results, and `raw.<field>` for any
  survey field.
- **Cross-match.** CSV catalogs indexed by HEALPix (`cdshealpix`) at start-up. Cone queries per
  alert. Results feed expressions and the decision payload.
- **Observability.** Prometheus `/metrics`, `/healthz`, `/readyz` over HTTP. Stage latency
  histograms (decode, eval, deliver, end-to-end in engine), alert age vs Kafka timestamp, consumer
  lag from librdkafka stats, seconds since the last upstream message, DLQ and retry counters.
  JSON logs. File runs also print an exact HDR-histogram latency summary.
- **Shutdown.** SIGINT/SIGTERM stop the source, drain in-flight work, commit, and exit.

## What v0.1 does not do

Exactly-once Kafka transactions, email sink (use a webhook), DLQ redrive command, stateful
cross-alert features (all features come from the history inside each alert), dynamic scaling,
Rubin integration endpoint run, Kubernetes manifests.

## Validation plan (Phase 4, tomorrow)

1. ZTF night replay from file: throughput, exact latency percentiles, decision count.
2. Same night, killed mid-run and resumed from checkpoint: every alert decided, duplicates only in
   the window after the last checkpoint, none lost.
3. Kafka path (needs Docker/Redpanda): `asteria produce` at 1,100 alerts/s into a topic, `asteria
   run` consuming it, kill -9 during the run, verify the decision set against the file run.
4. Webhook sink against a flaky local endpoint: retries, DLQ, no loss.
