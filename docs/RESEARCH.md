# Phase 1 research

Survey date: 2026-12-09. Every claim has a link. Items marked **[unverified]** come from a single
secondary source or were not checked against a primary document. Items marked **[not found]** were
looked for and not found.

## 1. The Rubin alert stream

### 1.1 Status and volume

- First world-public alerts reached the community brokers on 2026-02-24; about 800,000 alerts went
  out that night. ([NOIRLab](https://noirlab.edu/public/news/noirlab2605/),
  [GeekWire](https://www.geekwire.com/2026/rubin-observatory-data-alert/))
- Official long-run figure: up to ~7 million alerts per night, ~20 billion over the ten-year survey.
  ([Rubin first-alerts release](https://rubinobservatory.org/news/first-alerts))
- The Prompt Processing paper uses "10,000 alerts per visit and 10 million per night" and reports
  4 million alerts sent in 1-2 hours on 2026-07-01 and 07-02 during commissioning.
  ([arXiv:2603.19541](https://arxiv.org/pdf/2603.19541))
  - Derived: 4M in 1-2 h is **~550-1,100 alerts/s** sustained, well above the ~333 alerts/s
    "average" figure (10k per 30 s visit) used elsewhere. Traffic is bursty: one visit's alerts land
    together.
- BOOM paper quotes "~2×10^7 alerts per night" in its abstract and ~10^7 in its introduction.
  ([arXiv:2511.00164](https://arxiv.org/html/2511.00164v1)) The range in the literature is 7-20M;
  10M is a fair planning number.
- LSST survey start reported as 2026-06-30. **[unverified]**, one press source:
  ([TechTimes](https://www.techtimes.com/articles/319434/20260701/rubin-observatory-begins-lsst-nightly-7-million-alert-stream-will-test-if-dark-energy-evolves.htm))
- Coverage is limited by difference-imaging templates. A 2026-05-21 deployment raised template area
  by more than 10x (r: 905 deg², i: 1444 deg²), but gaps remain and close "over months (or at worst a
  year)". ([forum: template coverage](https://www.rubin.community/t/expanding-template-coverage-for-alert-production/12024),
  [forum: 2026 ED138](https://www.rubin.community/t/why-does-dwarf-planet-candidate-2026-ed138-appear-in-rubin-s-internal-data-but-not-in-the-alert-stream/12892))

### 1.2 Latency

- Requirement: world-public alerts within 60 s of shutter close.
  ([LDM-612](https://ldm-612.lsst.io/LDM-612.pdf), [Rubin key numbers](https://rubinobservatory.org/for-scientists/rubin-101/key-numbers))
- The 2026 Prompt Processing paper states 60-120 s. ([arXiv:2603.19541](https://arxiv.org/pdf/2603.19541))
  Press says "within two minutes". ([NOIRLab](https://noirlab.edu/science/news/announcements/sci26008))
- **[not found]** a published histogram of measured shutter-to-broker latency.
- Closest measured end-to-end number: the GOATS team picked an alert within 7 min of the alert
  timestamp and triggered Gemini follow-up within 21 min (34 min overall). They say speed was not
  their main goal. ([arXiv:2606.28645](https://arxiv.org/pdf/2606.28645))
- Rubin's ToO system handles external triggers in <5 s; this is a different path (triggers into
  Rubin, not alerts out). ([arXiv:2607.00217](https://arxiv.org/html/2607.00217))

### 1.3 Distribution system

- Kafka with Avro in the Confluent wire format (magic byte + 4-byte schema id), Confluent Schema
  Registry, default one-week retention proposed, daily topics proposed.
  ([DMTN-093](https://dmtn-093.lsst.io))
- Kafka on Kubernetes via Strimzi and strimzi-registry-operator, Helm charts in `lsst-sqre/phalanx`.
  ([integration endpoint doc](https://github.com/lsst-dm/sample_alert_info/blob/main/doc/alert_stream_integration_endpoint.md))
- Earlier design (DMTN-165) weighed a ~200-byte notification stream plus fetch-on-demand, because
  10,000 alerts × 82 KB in a 5 s slice needs >1 Gbps outbound. ([DMTN-165](https://dmtn-165.lsst.io/v/DM-52718/DMTN-165.pdf))
  - Derived: 10M alerts × ~82 KB ≈ **~0.8 TB/night** of raw alert payload, mostly cutouts.
- Integration-testing endpoint: `usdf-alert-stream-dev.lsst.cloud:9094`, SASL SCRAM-SHA-512 without
  TLS, one topic `alerts-simulated` (one visit replayed every 37 s, 45 partitions, RF 2, 60-day
  expiry). Read access is granted to community brokers; the page does not say how others get
  credentials. Schema registry `https://usdf-alert-schemas-dev.slac.stanford.edu` is open for GET.
  ([integration endpoint doc](https://github.com/lsst-dm/sample_alert_info/blob/main/doc/alert_stream_integration_endpoint.md))
- Access: alerts are world-public with no proprietary period, but the full stream goes only to the
  seven full-stream brokers. Rubin plans "up to 20 community alert filters", run with ANTARES, that
  anyone can use. ([Rubin alerts & brokers](https://rubinobservatory.org/for-scientists/data-products/alerts-and-brokers))
  Images and data releases carry a two-year proprietary period.
  ([Rubin data policy](https://rubinobservatory.org/for-scientists/data-products/data-policy))

### 1.4 Alert schema

- Current schema: **11.2** (`schema/latest.txt` in `lsst/alert_packet`, checked via GitHub API
  2026-12-09). Majors 3-11 exist; minor versions are FORWARD_TRANSITIVE within a major; registry ids
  encode `MAJOR*100+MINOR` (11.2 → 1102). ([lsst/alert_packet](https://github.com/lsst/alert_packet))
- Top-level fields of `lsst.v11_2.alert`: `diaSourceId`, `observation_reason`, `target_name`,
  `diaSource` (109 fields), `prvDiaSources[]`, `prvDiaForcedSources[]` (14 fields each),
  `diaObject` (82 fields), `ssSource` (39 fields), `mpc_orbits`, `cutoutDifference`,
  `cutoutScience`, `cutoutTemplate`. (Read from the `.avsc` files at
  [schema/11/2](https://github.com/lsst/alert_packet/tree/main/python/lsst/alert/packet/schema/11/2).)
- `lsst/alert_packet` is **GPL-3.0**. (GitHub API.) See open questions in PROBLEM.md.
- Sample data: `lsst-dm/sample_alert_info` has 2020-era HiTS/DECam precursor alerts (~50 GB) and
  500k simulated solar-system alerts. Snappy Avro, schema embedded, old schema; last push 2025-02.
  ([sample_alert_info](https://github.com/lsst-dm/sample_alert_info))
- Schema churn is real: rotated cutouts, a new reliability model, missing comet association fields
  were all forum topics in 2026.
  ([forum category](https://www.rubin.community/c/sci/alertsbrokers/46)) **[titles only, threads not read]**

## 2. Brokers

Repo data from the GitHub API on 2026-12-09 ("pushed" = last push).

| Broker | Stack | Lang | Licence | Activity | Claimed latency / scale |
|---|---|---|---|---|---|
| **Babamul (BOOM)** | Kafka → Valkey queues → Rust workers → MongoDB; ONNX via `ort` | **Rust** | MIT | pushed 2026-12-08; 100 commits since 2026-11-01; 16 contributors | ~2.5x LSST rate on one 32-core box, ~8x Kowalski, <10 workers; **no latency figure** |
| Fink | Spark Structured Streaming, Kafka, HBase, HDFS | Python | Apache-2.0 | pushed 2026-12-08 | ~10 alerts/s/core; tested to 100k alerts/min (2020); goal "minutes" |
| Lasair | Kafka → Cassandra + Sherlock context → SQL user filters → Kafka/email | Python | Apache-2.0 | pushed 2026-12-08 | no published latency figure |
| ALeRCE | Kafka steps on AWS/K8s; stamp + light-curve classifiers | Python | none on repo | pushed 2026-12-02 | stamp classifier "fraction of a sec", LC classifier "few tens of secs" |
| AMPEL | 4 tiers, DB-mediated, Python units | Python | BSD-3 | pushed 2026-12-05 | ZTF shutter→DESY "< 10 min" |
| ANTARES | filter cascade, catalog annotation, Python filters | Python | **[not checked]** | **[not checked]** | none published; hosts Rubin's community filters |
| Pitt-Google | Kafka→Pub/Sub, Cloud Run, BigQuery, GCS | Python | BSD-3 | pushed 2026-12-02 | per-alert, serverless; none published |
| SNAPS | downstream of ANTARES, solar system | **[not checked]** | | "a bit more debugging" in Feb 2026 | n/a |
| POI Broker | downstream of ANTARES, variable stars | **[not checked]** | | | n/a |

Sources:
- BOOM/Babamul: [arXiv:2511.00164](https://arxiv.org/html/2511.00164v1),
  [boom-astro/boom](https://github.com/boom-astro/boom), [ZTF page](https://www.ztf.caltech.edu/ztf-boom-babamul.html).
  User filters are MongoDB aggregation pipelines run batch-wise per filter; a no-code builder exists.
  The paper states **no** delivery semantics, no replay of the stream (only re-running filters over
  stored data), no monitoring. Queue bound: ~15,000 alerts / ~1 GB in Valkey.
  The README says worker counts are static; dynamic scaling is in progress.
- Fink: [arXiv:2009.10185](https://arxiv.org/pdf/2009.10185), [MNRAS](https://academic.oup.com/mnras/article/501/3/3272/5992334),
  [fink-broker](https://github.com/astrolabsoftware/fink-broker). Fink-to-user transfer for SSOs
  described as "not real-time, nor API-based" in Feb 2026.
  ([forum](https://www.rubin.community/t/using-brokers-to-get-solar-system-object-alerts/11628))
- Lasair: [How Lasair works](https://lasair.readthedocs.io/en/main/implementation.html),
  [RASTI 2024 / arXiv:2404.08315](https://www.arxiv.org/pdf/2404.08315),
  [lasair-lsst](https://github.com/lsst-uk/lasair-lsst). Output Kafka records deleted after 7 days;
  changing a filter's output clears its queue; each filter up to ~100 MB/day.
  ([forum: lite stream](https://www.rubin.community/t/possible-issue-with-lite-kafka-stream/11740),
  [forum: full alert](https://www.rubin.community/t/updating-kafka-stream-to-include-full-alert/11881),
  [forum: Fat Kafka streams](https://www.rubin.community/t/fat-kafka-streams/11620))
- ALeRCE: [arXiv:2008.03303](https://www.arxiv.org/pdf/2008.03303),
  [MMA workshop slides](https://indico.in2p3.fr/event/25290/contributions/104301/attachments/68400/96124/ALeRCE%20-%20Low-latency%20alerts%20&%20Data%20analysis%20for%20MMA%20Workshop-2.pdf),
  [alercebroker/pipeline](https://github.com/alercebroker/pipeline). Live on Rubin since 2026-02-25
  with "partial capabilities". ([forum](https://www.rubin.community/t/alerce-is-now-live-processing-rubin-alerts/11632))
- AMPEL: [A&A 2019](https://www.aanda.org/articles/aa/full_html/2019/11/aa35634-19/aa35634-19.html),
  [DESY slides](https://indico.desy.de/event/23329/contributions/49819/attachments/32194/40295/AMPEL_at_DESY.pdf),
  [Ampel-core](https://github.com/AmpelProject/Ampel-core).
- ANTARES: [arXiv:2011.12385](https://arxiv.org/pdf/2011.12385v1), [DMTN-226](https://dmtn-226.lsst.io/DMTN-226.pdf)
  (proposes ANTARES as Rubin's filtering service; "execution latency will not be guaranteed").
- Pitt-Google: [docs](https://pitt-broker.readthedocs.io/en/latest/working-notes/troyraen/Rubin-stream-test/README.html),
  [PCW 2023 slides](https://project.lsst.org/meetings/rubin2023/sites/default/files/Rubin%20PCW%202023_%20Pitt-Google%20Broker_0.pdf),
  [Pitt-Google-Broker](https://github.com/mwvgroup/Pitt-Google-Broker).
- SNAPS / POI: [Rubin alerts & brokers](https://rubinobservatory.org/for-scientists/data-products/alerts-and-brokers),
  [SNAPS talk](https://project.lsst.org/meetings/rubin-2024/solar-system-notification-alert-processing-system-snaps-lsst-downstream-broker-trilling),
  [SNAPS forum thread](https://www.rubin.community/t/status-of-snaps-and-the-possiblity-rubin-assembly-for-the-snaps-broker/11649).

### 2.1 Operational evidence from 2026 (forum)

- Mar 2026: Lasair users saw "0 alerts" for ~6 days; cause was Rubin engineering (optical control
  tests). Lasair's 7-day Kafka retention means downstream consumers cannot replay past a week.
  ([thread](https://www.rubin.community/t/possible-issue-with-lite-kafka-stream/11740))
- Jul 2026: a Lasair filter matched live objects via REST but incremental matches did not arrive
  over Kafka; fixed after a night, root cause not stated.
  ([thread](https://www.rubin.community/t/very-simple-filter-matches-real-objects-but-incremental-matches-arent-delivered-via-kafka/12277))
- No forum thread found that quantifies per-alert latency. **[not found]**

## 3. ZTF alert stream

- Public, Avro, schema v4.02 (older 3.x, 1.8 also archived). 0.6-1.2M alerts/night (~70 GB/night),
  peaks >2M; other sources say 10^5-10^6.
  ([ZTF alert stream](https://www.ztf.caltech.edu/ztf-alert-stream.html),
  [ZTF lessons paper](https://ui.adsabs.harvard.edu/abs/2019ASPC..523..485J/abstract),
  [Pitt-Google listings](https://mwvgroup.github.io/pittgoogle-client/listings.html))
- ZTF-3 runs to 2026-12-31. **[not found]** any announcement of what follows.
  ([ZTF for astronomers](https://www.ztf.caltech.edu/ztf-for-astronomers.html))
- Nightly tarballs of public alerts exist on the ZTF archive (`ztf.uw.edu/alerts/public/`).
  **[unverified in this session]**: from prior knowledge, not fetched.
- Relevance: the only large, freely downloadable, real alert archive. The natural replay/benchmark
  corpus until Rubin offers a bulk archive.

## 4. Rust in astronomy and streaming

- **BOOM** (above) is the one Rust alert broker found. It is in production as Babamul.
- `cdshealpix` (HEALPix, nested + ring, cone/polygon queries; Apache-2.0/MIT) and `moc` (MOC 2.0:
  S-, T-, ST-MOC; streaming iterators) from CDS Strasbourg. These back MOCPy.
  ([cdshealpix](https://docs.rs/crate/cdshealpix/latest), [moc](https://docs.rs/crate/moc/latest))
- Streaming building blocks: `rdkafka` (librdkafka bindings) and `apache-avro`. **[from prior
  knowledge, not re-checked]** BOOM uses librdkafka-style native deps (`libssl`, `libsasl2`).
- ONNX inference in Rust via `ort`, used by BOOM. ([arXiv:2511.00164](https://arxiv.org/html/2511.00164v1))
- Crate name `asteria` is **taken** on crates.io: v1.0.0, "Safe Rust. No Deps. RL for the CPU.",
  published 2026-05-04, 38 downloads. `asteria-stream`, `asteria-engine`, `asteria-rs` return 404
  (free) as of 2026-12-09. ([crates.io API](https://crates.io/api/v1/crates/asteria))

## 5. Science latency needs (wedge context)

- TDEs: the Fink early-TDE module runs nightly and flags candidates on the rise for human vetting;
  76% recall, about half flagged before half-way to peak. Timescale is days, not seconds.
  ([arXiv:2507.17499](https://arxiv.org/abs/2507.17499))
- Fast transients that do need minutes: kilonovae and GW counterparts, GRB orphan afterglows.
  ([arXiv:2510.12932](https://arxiv.org/pdf/2510.12932), [arXiv:2412.05061](https://arxiv.org/pdf/2412.05061),
  [TDAMM white paper](https://arxiv.org/pdf/2607.22404))
- **[not found]** any source asking for sub-second broker-side decisions. The stated needs are
  "within minutes" to hours.

## 6. Space situational awareness

- Rubin does **not** send alerts for sources known to be artificial satellites; streaks are flagged
  in data products; glints may still leak through as bogus alerts.
  ([Rubin LEO sats FAQ](https://rubinobservatory.org/for-scientists/frequently-asked-questions/leo-sats))
- **[not found]** any Rubin product or policy aimed at SSA users.
