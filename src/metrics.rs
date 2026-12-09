use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use prometheus::{
    Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};

use crate::engine::now_ms;

pub struct Metrics {
    pub registry: Registry,
    pub received: IntCounter,
    pub alerts: IntCounter,
    pub decode_errors: IntCounter,
    pub source_errors: IntCounter,
    pub decisions: IntCounterVec,
    pub deliveries: IntCounterVec,
    pub stage: HistogramVec,
    pub alert_age: Histogram,
    pub in_flight: IntGauge,
    pub consumer_lag: IntGaugeVec,
    pub silence: IntGauge,
    /// Unix ms of the last message from upstream; 0 before the first one.
    pub last_message_ms: AtomicI64,
    pub source_running: AtomicBool,
}

impl Metrics {
    pub fn new() -> Metrics {
        let registry = Registry::new_custom(Some("asteria".into()), None).unwrap();
        let latency_buckets = prometheus::exponential_buckets(0.000_05, 2.0, 18).unwrap();
        let m = Metrics {
            received: IntCounter::new("messages_received_total", "Messages read from the source").unwrap(),
            alerts: IntCounter::new("alerts_total", "Alerts decoded and evaluated").unwrap(),
            decode_errors: IntCounter::new(
                "decode_errors_total",
                "Payloads that could not be decoded (sent to dead letter)",
            )
            .unwrap(),
            source_errors: IntCounter::new("source_errors_total", "Errors reading from the source").unwrap(),
            decisions: IntCounterVec::new(Opts::new("decisions_total", "Filter matches"), &["filter"]).unwrap(),
            deliveries: IntCounterVec::new(
                Opts::new(
                    "deliveries_total",
                    "Delivery attempts by outcome: ok, retry, dead_letter",
                ),
                &["sink", "result"],
            )
            .unwrap(),
            stage: HistogramVec::new(
                HistogramOpts::new(
                    "stage_seconds",
                    "Time per stage: eval (decode+filters), deliver, total (read to acked)",
                )
                .buckets(latency_buckets),
                &["stage"],
            )
            .unwrap(),
            alert_age: Histogram::with_opts(
                HistogramOpts::new(
                    "alert_age_seconds",
                    "Time from the upstream message timestamp to our read",
                )
                .buckets(prometheus::exponential_buckets(0.1, 2.0, 16).unwrap()),
            )
            .unwrap(),
            in_flight: IntGauge::new("in_flight", "Messages read but not yet fully delivered").unwrap(),
            consumer_lag: IntGaugeVec::new(Opts::new("consumer_lag", "Kafka consumer lag"), &["topic", "partition"])
                .unwrap(),
            silence: IntGauge::new(
                "seconds_since_last_message",
                "Seconds since the source last produced a message",
            )
            .unwrap(),
            last_message_ms: AtomicI64::new(0),
            source_running: AtomicBool::new(false),
            registry,
        };
        m.registry.register(Box::new(m.received.clone())).unwrap();
        m.registry.register(Box::new(m.alerts.clone())).unwrap();
        m.registry.register(Box::new(m.decode_errors.clone())).unwrap();
        m.registry.register(Box::new(m.source_errors.clone())).unwrap();
        m.registry.register(Box::new(m.decisions.clone())).unwrap();
        m.registry.register(Box::new(m.deliveries.clone())).unwrap();
        m.registry.register(Box::new(m.stage.clone())).unwrap();
        m.registry.register(Box::new(m.alert_age.clone())).unwrap();
        m.registry.register(Box::new(m.in_flight.clone())).unwrap();
        m.registry.register(Box::new(m.consumer_lag.clone())).unwrap();
        m.registry.register(Box::new(m.silence.clone())).unwrap();
        m
    }

    pub fn mark_message(&self) {
        self.received.inc();
        self.last_message_ms.store(now_ms(), Ordering::Relaxed);
    }

    pub fn seconds_since_last_message(&self) -> Option<i64> {
        match self.last_message_ms.load(Ordering::Relaxed) {
            0 => None,
            t => Some((now_ms() - t) / 1000),
        }
    }

    pub fn render(&self) -> String {
        self.silence.set(self.seconds_since_last_message().unwrap_or(-1));
        let mut buf = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}
