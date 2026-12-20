# Asteria

Asteria is an open-source Rust engine for low-latency filtering, cross-matching and alerting on
astronomical event streams. It starts with the Vera C. Rubin Observatory and ZTF alert streams and
aims to be telescope-agnostic, with pluggable inputs (Kafka/Avro first), filters and outputs. Its two
priorities are low, predictable per-alert decision latency and reliability at survey scale: replay
and backfill, no silent alert loss, back-pressure, and observability.

Status: **v0.1, early.** On one full night of ZTF public alerts (96,285 alerts, replayed on a laptop) it
added under 1 ms at p99 at 1,100 alerts/s and lost nothing across `kill -9`. Methods, numbers and limits are in
[docs/VALIDATION.md](docs/VALIDATION.md).

| Input | State |
|---|---|
| ZTF public alert archives, and the same packets over Kafka | tested on real data |
| Rubin alert packets (Confluent wire format + schema registry) | implemented, never tested on real Rubin alerts |
| Babamul ZTF and LSST streams ([examples/babamul.toml](examples/babamul.toml)) | implemented from Babamul's published schema, not yet run on the live stream |
| Lasair (JSON), Fink, ALeRCE and other broker streams | **not supported yet** |

Named after Asteria, the Greek Titan goddess of falling stars.

## What it does

```
Kafka topic / ZTF nightly .tar.gz  ->  decode (Avro container or Confluent wire + registry)
  ->  normalize (ZTF, Rubin)  ->  light-curve features + catalog cross-match
  ->  filter expressions  ->  JSONL / webhook / Kafka sinks  ->  commit offsets
```

- At-least-once delivery. Offsets (or the file checkpoint) only move past an alert after every
  decision for it reached every sink or the dead-letter file. Decision ids are stable
  (`<filter>:<survey>:<alert_id>`), so consumers can dedupe.
- Nothing is dropped silently: undecodable payloads and deliveries that exhaust their retry budget
  are written to a dead-letter file with the reason.
- Bounded queues give back-pressure from slow sinks to the source.
- A sink that keeps failing past its retry budget drops to one attempt per decision until it
  recovers, so one dead webhook cannot stall the other sinks.
- `${NAME}` in the config is read from the environment, so passwords stay out of config files.
- Prometheus metrics on `/metrics`, plus `/healthz` and `/readyz` (503 when the upstream goes silent).

## Build

```bash
cargo build --release
```

On a path with spaces, set `CARGO_TARGET_DIR` to a path without spaces (librdkafka's configure
script does not handle them).

## Run on real ZTF data

```bash
curl -O https://ztf.uw.edu/alerts/public/ztf_public_20261208.tar.gz   # ~7.5 GB, one night
```

Point `paths` in [examples/ztf-fast-riser.toml](examples/ztf-fast-riser.toml) at the file, then:

```bash
asteria check -c examples/ztf-fast-riser.toml
```

```bash
asteria run -c examples/ztf-fast-riser.toml
```

Set `rate = 1100` in `[source]` to replay at roughly Rubin's burst rate. Stop with Ctrl-C and run
again: it resumes from the checkpoint.

Other commands:

```bash
asteria inspect data/ztf_public_20261208.tar.gz -n 3
```

```bash
asteria produce --brokers localhost:9092 --topic ztf --rate 1100 data/ztf_public_20261208.tar.gz
```

## Filters

Filters are expressions compiled at start-up. A comparison with a missing value is false.

```toml
[[filters]]
name = "young_fast_riser"
when = "positive && reliability >= 0.75 && ndet >= 2 && rise_rate >= 0.25 && !xmatch.stars"
sinks = ["decisions"]
fields = ["raw.drb"]
```

| Name | Meaning |
|---|---|
| `survey`, `alert_id`, `object_id`, `ra`, `dec`, `mjd`, `band` | alert identity and position |
| `mag`, `mag_err`, `flux`, `flux_err`, `positive`, `reliability` | current measurement (ZTF: `drb`, else `rb`) |
| `ndet`, `ndet_band`, `days_since_first`, `days_since_prev`, `days_since_nondet` | from the history in the packet |
| `rise_rate` | mag/day brightening against the previous same-band detection at least 1 h earlier |
| `peak_mag`, `gr_color`, `gal_b` | brightest mag, g-r within a day, galactic latitude |
| `xmatch.<catalog>`, `xmatch.<catalog>.sep` | catalog match within radius, separation in arcsec |
| `raw.<field>` | any field of the ZTF `candidate` / Rubin `diaSource`, then the top-level packet |

Operators: `== != < <= > >= && || !` (or `and or not`), parentheses, numbers, `'strings'`,
`true false null`.

## Licence

Apache-2.0. See [LICENSE](LICENSE).
