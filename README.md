# Asteria

Asteria is an open-source Rust engine for sub-second filtering, cross-matching and alerting on
astronomical event streams. It starts with the Vera C. Rubin Observatory alert stream and aims to be
telescope-agnostic, with pluggable inputs (Kafka/Avro first), pluggable filters and classifiers, and
pluggable outputs. Its two priorities are low, predictable per-alert decision latency and reliability
at survey scale: replay and backfill, no silent alert loss, back-pressure, and observability.

Status: Phase 1 (problem research). No engine code yet. See [docs/](docs/).

Named after Asteria, the Greek Titan goddess of falling stars.

## Licence

Apache-2.0. See [LICENSE](LICENSE).
