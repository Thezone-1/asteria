# Phase 4 validation (v0.1)

Run on 2026-12-12 against the success criteria in [PROBLEM.md §5](PROBLEM.md). Every number below
comes from a run in this session. Nothing is extrapolated unless it says "derived".

## Setup

- Machine: Apple M5 laptop, 10 cores, 16 GB RAM, macOS 27.2. Release build.
- Data: ZTF public alerts, night of 2026-11-28 (`ztf_public_20261128.tar.gz`, 4.78 GB,
  **96,285 alerts**), from https://ztf.uw.edu/alerts/public/.
- Kafka: Redpanda v26.2.2 in Podman 6.2.1 (VM with 4 CPUs, 4 GB), on the same laptop.
- Config: [examples/ztf-fast-riser.toml](../examples/ztf-fast-riser.toml) (3 filters, 1 catalog) and
  [examples/kafka-local.toml](../examples/kafka-local.toml). The catalog is the 2-row example
  watchlist, so cross-match cost against a real catalog is **not** measured here.
- Reference result: every run below produced the same set of **118 decisions**
  (117 `nuclear_riser`, 1 `young_fast_riser`, 0 `watchlist_hit`).

## Results against the criteria

| Criterion (PROBLEM.md §5) | Target | Measured | Status |
|---|---|---|---|
| Engine-added latency, read → delivered (file, 1,100 alerts/s, full night) | p50 < 10 ms, p99 < 100 ms, p99.9 < 500 ms | p50 0.61, p99 0.82, p99.9 1.19, max 12.6 ms | met |
| Same, Kafka source + Kafka and JSONL sinks (1,100/s, 30,000 alerts) | same | p50 0.71, p99 3.3, p99.9 7.0, max 15.5 ms | met |
| Sustained throughput with filters and cross-match | ≥ 3,000 alerts/s | 4,983 – 5,131 alerts/s (full night, 3 runs) | met (tiny catalog) |
| Burst: 10k-alert visit drained in 5 s | ≤ 5 s | ~2 s (derived from throughput, not run as a burst) | likely met |
| Loss under crash and restart | zero lost | file `kill -9` + resume: 118/118. Kafka `kill -9` during a live 1,100/s stream: 118/118 | met |
| Duplicates | none after dedupe | file: 0 duplicates. Kafka: 8 duplicate lines, same ids, so they dedupe | met for at-least-once with stable ids; exactly-once not built |
| Backfill = live | identical decisions | identical set in all 8 full-night runs (file, rate-limited, killed, Kafka, webhook, dead sink) | met |
| Observability | latency per stage, lag, upstream silence | Prometheus histograms per stage, consumer lag, `seconds_since_last_message`, `/readyz` 503 on silence | met, not load-tested |
| Rubin schema 11.x minor upgrades without restart | no restart | not tested: no real Rubin alerts available to us | **open** |

Memory: peak RSS 29 MB at 1,100 alerts/s; 514 MB at full speed (the 4,096-message queue holds
whole alerts with cutouts).

## Runs

1. **Full night, full speed.** 96,285 alerts in 19.3 s (4,983/s), 0 decode errors, 0 dead letters.
   Read → delivered p50 824 ms: this is queueing with a full 4,096-message queue (4,096 ÷ ~5,000/s),
   not service time. Decode + filter per alert: p50 1.99 ms, p99 2.96 ms with all cores busy.
2. **Full night at 1,100/s.** 87.5 s. Latency as in the table. Decode + filter p50 0.59 ms.
3. **File kill and resume.** `kill -9` after 8 s; checkpoint was at entry 41,875. The resumed run
   read exactly the other 54,410 alerts. 118/118 decisions, 0 duplicates. Resume re-reads the
   archive up to the checkpoint (no seek in gzip), which took most of the 16 s second run.
4. **Kafka, live stream, kill -9.** Producer at 1,100/s for the whole night; consumer killed 30 s
   in with lag 1,723. Restarted at once. 118/118 decisions in the JSONL sink and 126 records in the
   output topic (8 duplicates). Lag back to 0 when the producer finished, 60 s after the kill. The
   restarted consumer's p99 was ~1 s because it first drained the backlog that built up during
   the 10 s session timeout.
5. **Kafka steady state.** 30,000 alerts at 1,100/s, no kill. Latency as in the table.
6. **Flaky webhook.** Webhook failing 30% of requests with 503 and hanging 2% past the 2 s
   timeout ([scripts/flaky_webhook.py](../scripts/flaky_webhook.py)). 70 retries (2 of them
   timeouts), 0 dead letters, 118/118 idempotency keys accepted, identical to the reference.
7. **Dead webhook.** Nothing listening, 5 s retry budget. All 118 decisions went to the dead-letter
   file with the error, the JSONL sink still got all 118, and the checkpoint reached the end.

## Second machine: Linux server (2026-12-21)

Same night, same configs, same runs except Kafka, on a small Linux box: Intel i7-1165G7 laptop CPU
(4 cores, 8 threads), Ubuntu in WSL2 with 4 GB of RAM, Rust 1.100.1. The build includes the
Babamul parser and the dead-sink breaker described below. All 20 tests pass there.

| Run | Result |
|---|---|
| Full night, full speed | 96,285 alerts in 36.2 s (2,658/s), 118 decisions, 0 errors, peak RSS 66 MB |
| Full night at 1,100/s | read → delivered p50 1.10, p99 2.51, p99.9 3.72, max 11.6 ms, peak RSS 30 MB |
| `kill -9` at entry 32,924, then resume | 118/118 decisions; 6 duplicate lines (alerts after the last checkpoint were redone), same ids |
| Flaky webhook (30% 503, 2% hangs) | 70 retries, 0 dead letters, 118/118 idempotency keys |
| Dead webhook, 5 s budget | 2,643/s, 118 dead-lettered, max read → delivered 10.9 s |

The decision set is identical to the Mac runs in every case.

The dead-webhook run is the one that changed. Before the breaker, the same run on this machine
(2026-12-14) fell to 1,006 alerts/s with a worst case of 65.5 s, because every failed delivery
held a sink task for its whole retry budget. Now the first failures use the budget and later ones
get a single attempt until the sink answers again, so throughput stays at the normal rate and
nothing is lost: every decision is in the dead-letter file.

The file source can produce duplicates after a crash (6 here, 0 on the Mac): decisions written
after the last checkpoint are written again on resume. This is the at-least-once contract.

## Bugs found by these runs, fixed

- **Workers starved commits and sinks.** Decode workers never yielded to the Tokio scheduler, so at
  full speed the commit loop ran once in 19 s and an alert with a decision waited 18.6 s in a sink
  task. The commit point stalled at 30,583 while 65,702 alerts were done, so a crash would have
  replayed up to 65k alerts. Fixed by yielding after each message. After the fix, commits move every
  second, in-flight stays at the queue bound (~4,100) and the max read → delivered fell to 0.85 s.
- **`asteria produce` lost a truncated archive.** It returned before flushing. Fixed earlier today.
- **Crashed consumer held partitions for 45 s** (librdkafka default session timeout). Default now
  10 s. Fixed earlier today.

## Known limits (not fixed in v0.1)

- **A dead sink slowed everything.** Fixed: see the Linux server section.
- **Decode cost.** ~0.6 ms per alert even when idle, mostly Avro decoding of cutouts and 30 days of
  history into generic values. Skipping cutouts is the obvious next step.
- **Single machine, one night, ZTF only.** No real Rubin alerts, no multi-instance consumer group,
  no catalog of realistic size (Gaia, Legacy Survey) for cross-match cost.
- **Duplicates after a Kafka crash** are expected (at-least-once). Exactly-once with Kafka
  transactions is not built.

## Reproduce

```bash
curl -O https://ztf.uw.edu/alerts/public/ztf_public_20261128.tar.gz
```

Point `paths` in `examples/ztf-fast-riser.toml` at the file, set `rate`, and:

```bash
/usr/bin/time -l asteria run -c examples/ztf-fast-riser.toml
```

Kafka: start Redpanda on `localhost:9092`, then

```bash
asteria produce --brokers localhost:9092 --topic ztf --rate 1100 data/ztf_public_20261128.tar.gz
```

```bash
asteria run -c examples/kafka-local.toml
```
