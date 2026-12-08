# Phase 1 problem statement

Status: draft for review, 2026-12-09. Evidence links point into [RESEARCH.md](RESEARCH.md).

## 1. The problem in one paragraph

Rubin sends ~10M alerts a night (bursts of ~550-1,100 alerts/s) to seven brokers. Each broker is a
small academic team running a Python stack, except Babamul, which is Rust. Users downstream of a
broker get filtered Kafka streams with short retention, quotas, and no stated delivery guarantees.
The question for Asteria is not "can anyone filter Rubin alerts fast" (BOOM shows Rust can), but
"is there a reusable, reliable, embeddable engine that a broker team or a downstream user can run to
make per-alert decisions with known latency and no silent loss?" Today nobody publishes those
numbers, and each team builds its own plumbing.

## 2. Users and their actual pain

| User | What they do | Pain with evidence | Pain that is assumed, not shown |
|---|---|---|---|
| Broker teams (ALeRCE, AMPEL, ANTARES, Fink, Lasair, Pitt-Google) | ingest full stream, enrich, classify, republish | Small teams on Python/Spark stacks; scale designed for "minutes" (Fink, AMPEL). Lasair: 7-day output retention, queue cleared on filter change, ~100 MB/day per filter. ALeRCE live with "partial capabilities". | That they want to swap core plumbing. They have years of investment. Unknown appetite. |
| Babamul/BOOM team | same, in Rust | Paper states no delivery semantics, replay, monitoring or latency figures. Static worker counts. | That they would adopt an outside engine rather than extend BOOM. |
| Downstream filter users (survey scientists, TOM/marshal users like GOATS) | subscribe to broker streams, run own logic, trigger follow-up | Silent gaps: 6-day Rubin outage looked like "0 alerts"; Lasair Kafka matches not delivered for a night. GOATS: 7 min to select, 21-34 min to trigger follow-up. | That they need sub-second. Their stated needs are minutes. |
| Follow-up observatories | consume triggers | Human vetting dominates (Fink TDE module emits a nightly list). | Any need for machine-speed triggers outside GW/GRB/kilonova. |
| SSA operators (later) | track satellites/debris | Rubin drops known satellites from alerts. | That Rubin alerts are useful to them at all. Likely weak. |

## 3. Where the latency and reliability gaps really are

Latency budget for one alert, as far as evidence allows:

1. Shutter to alert at Rubin: 60-120 s (target; no measured histogram published).
2. Rubin Kafka to broker ingest: **[not found]**.
3. Broker processing: seconds (BOOM, by throughput) to minutes (Fink, AMPEL design goal).
4. Broker republish to downstream user: **[not found]**.
5. Downstream decision to follow-up trigger: GOATS measured 7 min select, 21 min to Gemini.

So the end-to-end path is minutes, dominated by stages 1 and 5. A sub-second engine shrinks one hop
from seconds to milliseconds. It cannot make the end-to-end path sub-second.

Reliability gaps with evidence:
- No broker publishes delivery semantics (at-least-once / exactly-once) or end-to-end loss figures.
- Replay is short: Rubin proposes ~7-day retention (DMTN-093); Lasair output is 7 days.
- Upstream gaps (outages, template coverage) are invisible to a downstream consumer: "no alerts" and
  "broken pipeline" look the same.
- No latency observability is published by any broker. **[not found]**

## 4. Hard constraints

- **Data access.** The full stream is for the seven brokers only. We can use: (a) broker republished
  streams (Lasair, Fink, ALeRCE, Pitt-Google Pub/Sub, Babamul), which are filtered and quota-bound;
  (b) the Rubin integration endpoint (simulated, credentials for brokers); (c) the ZTF public alert
  archive for volume replay; (d) old Rubin sample alerts (2020 schema).
- **Schemas.** Rubin schema 11.2 today, forward-transitive only within a major; majors 3-11 in four
  years. ZTF 4.02. Must handle registry-driven schema evolution without redeploy.
- **Volume.** Plan for 10M alerts/night, ~0.8 TB/night of raw payload (mostly cutouts),
  bursts of ~1,100 alerts/s, ~82 KB per alert, ~10k alerts per visit arriving together.
- **Licences.** `lsst/alert_packet` is GPL-3.0. Vendoring its `.avsc` files or generated code into
  an Apache-2.0 repo needs care (fetch from the registry at runtime instead). Alerts themselves are
  world-public. BOOM is MIT, so reuse and comparison are allowed.
- **Name.** Crate `asteria` is taken on crates.io. `asteria-stream` is free (2026-12-09).

## 5. Success criteria for the wedge (proposed, to confirm)

Measured on ZTF public-archive replay and the Rubin integration endpoint, on one commodity box
(state CPU, RAM, disk), reported with the harness committed in the repo:

| Criterion | Target |
|---|---|
| Engine-added latency, Kafka consume → decision emitted | p50 < 10 ms, p99 < 100 ms, p99.9 < 500 ms |
| Sustained throughput with filters + one catalog cross-match | ≥ 3,000 alerts/s (≈3x Rubin burst) |
| Burst absorption | 10k-alert visit drained within 5 s, no drops |
| Loss under replay and crash | zero lost, zero duplicate decisions across kill -9 / restart / rebalance (at-least-once in, idempotent out) |
| Backfill | replay one full ZTF night with identical decisions to the live run |
| Observability | per-alert latency histogram per stage, consumer lag, upstream-silence detection exposed as Prometheus metrics |
| Schema evolution | Rubin 11.x minor upgrades handled without restart |

Comparison point: BOOM on the same hardware and data, since its benchmark is public
(DOI 10.22002/640bx-nbn45).

## 6. Non-goals for v1

- Being a full broker (archive, web portal, user accounts, ML training).
- Image processing or difference imaging.
- New classifiers. We run existing ONNX models or simple rules.
- Multi-survey light-curve merging.
- SSA feeds, satellite tracking, commercial space data.
- Exactly-once across external sinks like email or webhooks (idempotency keys instead).

## 7. Risks

1. **BOOM already occupies "fast Rust broker".** Active team, in production, MIT. Head-on overlap
   wastes effort. Differentiation must be reliability semantics, embeddability and
   latency-observability, or cooperation with BOOM.
2. **Sub-second is not the binding constraint.** Upstream is 1-2 min and human vetting is minutes to
   hours. The pitch must be "the engine never adds latency and never loses alerts", not "seconds to
   science".
3. **No privileged access.** Downstream streams are quota-limited and filtered, so we cannot show a
   10M/night live run until a broker cooperates. Replay is the honest benchmark.
4. **Adoption.** Broker teams are small and invested in their stacks. A tool nobody runs in
   production does not become DuckDB.
5. **Funding gravity.** Grant-funded field; little budget for new infra.

## 8. Open questions

1. Is the target user a broker team (engine inside a broker) or a downstream user (engine on top
   of a broker stream)? This decides most of the Phase 2 architecture.
2. Do we compete with, complement, or contribute to BOOM?
3. Which fast transient do we pick for the wedge, given TDEs are a days-scale problem? Candidates:
   kilonova/GW counterpart, GRB orphan afterglow, or "any rare class, with guaranteed delivery".
4. Crate name: `asteria-stream`, or something else?
5. Can we get read credentials for the Rubin integration endpoint without being a broker?
6. GPL-3.0 schema repo: fetch schemas from the registry at runtime only?
