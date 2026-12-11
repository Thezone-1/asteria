use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use hdrhistogram::Histogram;

use crate::config::{Config, SourceConfig};
use crate::engine::{Decision, Engine};
use crate::metrics::Metrics;
use crate::sink::{DeadLetter, Sink};
use crate::source::{Committer, Envelope, FileSource, KafkaSource, Stop};
use crate::tracker::{PartKey, Tracker};

struct Outcome {
    key: PartKey,
    offset: i64,
    position: String,
    read_at: Instant,
    decisions: Vec<(Decision, Vec<u8>, Vec<usize>)>,
}

#[derive(Debug)]
pub struct Summary {
    pub messages: u64,
    pub alerts: u64,
    pub decode_errors: u64,
    pub source_errors: u64,
    pub decisions: BTreeMap<String, u64>,
    pub dead_letters: u64,
    pub elapsed: Duration,
    /// Decode + feature + cross-match + filter time per message, in microseconds.
    pub eval_us: Histogram<u64>,
    /// From the read to the last sink ack, in microseconds; includes queueing.
    pub total_us: Histogram<u64>,
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = self.elapsed.as_secs_f64();
        let q = |h: &Histogram<u64>, p: f64| h.value_at_quantile(p) as f64 / 1000.0;
        writeln!(
            f,
            "messages      {}  ({:.0}/s over {:.1}s)",
            self.messages,
            self.messages as f64 / secs,
            secs
        )?;
        writeln!(f, "alerts        {}", self.alerts)?;
        writeln!(
            f,
            "decode errors {}   source errors {}   dead letters {}",
            self.decode_errors, self.source_errors, self.dead_letters
        )?;
        for (name, n) in &self.decisions {
            writeln!(f, "filter        {name}: {n}")?;
        }
        for (label, h) in [("eval ms ", &self.eval_us), ("total ms", &self.total_us)] {
            writeln!(
                f,
                "{label}      p50 {:.3}  p99 {:.3}  p99.9 {:.3}  max {:.3}",
                q(h, 0.5),
                q(h, 0.99),
                q(h, 0.999),
                h.max() as f64 / 1000.0
            )?;
        }
        Ok(())
    }
}

fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 3_600_000_000, 3).unwrap()
}

pub struct Pipeline {
    pub metrics: Arc<Metrics>,
    pub tracker: Arc<Tracker>,
    pub stop: Stop,
}

impl Default for Pipeline {
    fn default() -> Self {
        Pipeline {
            metrics: Arc::new(Metrics::new()),
            tracker: Arc::new(Tracker::default()),
            stop: Stop::default(),
        }
    }
}

impl Pipeline {
    pub async fn run(&self, cfg: &Config, max_messages: Option<u64>) -> Result<Summary> {
        let metrics = self.metrics.clone();
        let tracker = self.tracker.clone();
        let stop = self.stop.clone();
        let engine = Arc::new(Engine::from_config(cfg)?);
        let sinks: Arc<Vec<Sink>> = Arc::new(cfg.sinks.iter().map(Sink::from_config).collect::<Result<_>>()?);
        let dead_letter = Arc::new(DeadLetter::open(&cfg.delivery.dead_letter)?);
        let budget = cfg.delivery.retry_budget;

        let (tx, rx) = flume::bounded::<Envelope>(cfg.engine.queue);
        let (otx, orx) = flume::bounded::<Outcome>(cfg.engine.queue);
        let started = Instant::now();

        let (committer, source_task): (Arc<Committer>, tokio::task::JoinHandle<()>) = match &cfg.source {
            SourceConfig::File {
                paths,
                rate,
                checkpoint,
            } => {
                let src = FileSource::new(paths, *rate, checkpoint.clone(), max_messages)?;
                let committer = Arc::new(src.committer());
                let (t, m, s) = (tracker.clone(), metrics.clone(), stop.clone());
                (committer, tokio::task::spawn_blocking(move || src.run(tx, t, m, s)))
            }
            SourceConfig::Kafka {
                brokers,
                topics,
                group_id,
                properties,
                ..
            } => {
                let src = KafkaSource::new(
                    brokers,
                    topics,
                    group_id,
                    properties,
                    tracker.clone(),
                    metrics.clone(),
                    max_messages,
                )?;
                let committer = Arc::new(src.committer());
                let (t, m, s) = (tracker.clone(), metrics.clone(), stop.clone());
                (committer, tokio::spawn(src.run(tx, t, m, s)))
            }
        };

        let workers = if cfg.engine.workers == 0 {
            std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
        } else {
            cfg.engine.workers
        };
        let mut worker_tasks = Vec::new();
        for _ in 0..workers {
            let (rx, otx) = (rx.clone(), otx.clone());
            let (engine, metrics, tracker, dead_letter, stop) = (
                engine.clone(),
                metrics.clone(),
                tracker.clone(),
                dead_letter.clone(),
                stop.clone(),
            );
            worker_tasks.push(tokio::spawn(async move {
                let (mut eval_h, mut total_h) = (histogram(), histogram());
                while let Ok(env) = rx.recv_async().await {
                    let position = env.position();
                    let t0 = Instant::now();
                    let result = engine.process(&env.payload, &position).await;
                    let eval = t0.elapsed();
                    metrics.stage.with_label_values(&["eval"]).observe(eval.as_secs_f64());
                    eval_h.saturating_record(eval.as_micros() as u64);
                    let decisions = match result {
                        Ok(ev) => {
                            metrics.alerts.inc_by(ev.alerts as u64);
                            for (d, _, _) in &ev.decisions {
                                metrics.decisions.with_label_values(&[&d.filter]).inc();
                            }
                            ev.decisions
                        }
                        Err(e) => {
                            metrics.decode_errors.inc();
                            tracing::warn!(position, error = format!("{e:#}"), "undecodable message");
                            if let Err(dl) = dead_letter.decode_failure(&position, env.payload.len(), &e) {
                                // Without a dead-letter record the message must stay uncommitted.
                                tracing::error!(error = %dl, "dead-letter write failed, stopping");
                                stop.trigger();
                                continue;
                            }
                            Vec::new()
                        }
                    };
                    if decisions.is_empty() {
                        finish(&tracker, &metrics, &env.key, env.offset, env.read_at, &mut total_h);
                    } else {
                        let o = Outcome {
                            key: env.key,
                            offset: env.offset,
                            position,
                            read_at: env.read_at,
                            decisions,
                        };
                        if otx.send_async(o).await.is_err() {
                            break;
                        }
                    }
                    // Decoding is CPU work and a full queue never makes recv_async wait, so without
                    // this the workers hold every runtime thread and sinks and commits starve.
                    tokio::task::yield_now().await;
                }
                (eval_h, total_h)
            }));
        }
        drop((rx, otx));

        let mut sink_tasks = Vec::new();
        for _ in 0..cfg.engine.sink_tasks.max(1) {
            let orx = orx.clone();
            let (sinks, metrics, tracker, dead_letter, stop) = (
                sinks.clone(),
                metrics.clone(),
                tracker.clone(),
                dead_letter.clone(),
                stop.clone(),
            );
            sink_tasks.push(tokio::spawn(async move {
                let mut total_h = histogram();
                let mut dead = 0u64;
                while let Ok(o) = orx.recv_async().await {
                    let t0 = Instant::now();
                    let mut recorded = true;
                    for (d, body, targets) in &o.decisions {
                        for &i in targets {
                            let sink = &sinks[i];
                            let retry = || metrics.deliveries.with_label_values(&[&sink.name, "retry"]).inc();
                            match sink.deliver_with_retry(d, body, budget, retry).await {
                                Ok(()) => metrics.deliveries.with_label_values(&[&sink.name, "ok"]).inc(),
                                Err(e) => {
                                    dead += 1;
                                    metrics.deliveries.with_label_values(&[&sink.name, "dead_letter"]).inc();
                                    tracing::error!(sink = %sink.name, decision = %d.id, error = format!("{e:#}"), "delivery gave up, dead-lettered");
                                    if let Err(dl) = dead_letter.delivery_failure(&o.position, &sink.name, d, &e) {
                                        tracing::error!(error = %dl, "dead-letter write failed, stopping");
                                        stop.trigger();
                                        recorded = false;
                                    }
                                }
                            }
                        }
                    }
                    metrics.stage.with_label_values(&["deliver"]).observe(t0.elapsed().as_secs_f64());
                    if recorded {
                        finish(&tracker, &metrics, &o.key, o.offset, o.read_at, &mut total_h);
                    }
                }
                (total_h, dead)
            }));
        }
        drop(orx);

        let commit_loop = {
            let (tracker, committer) = (tracker.clone(), committer.clone());
            let interval = cfg.engine.commit_interval;
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(interval);
                loop {
                    tick.tick().await;
                    let commits = tracker.take_commits();
                    tracing::debug!(?commits, in_flight = tracker.in_flight(), "commit");
                    if let Err(e) = committer.commit(&commits, false) {
                        tracing::warn!(error = %e, "periodic commit failed");
                    }
                }
            })
        };

        source_task.await.context("source task")?;
        let (mut eval_us, mut total_us) = (histogram(), histogram());
        for w in worker_tasks {
            let (e, t) = w.await?;
            eval_us.add(e).ok();
            total_us.add(t).ok();
        }
        let mut dead_letters = 0;
        for s in sink_tasks {
            let (t, d) = s.await?;
            total_us.add(t).ok();
            dead_letters += d;
        }
        commit_loop.abort();
        committer
            .commit(&tracker.take_commits(), true)
            .context("final commit")?;
        if tracker.in_flight() > 0 {
            tracing::warn!(
                in_flight = tracker.in_flight(),
                "stopped with uncommitted messages; they will be read again"
            );
        }

        let decisions = engine
            .filters
            .iter()
            .map(|f| (f.name.clone(), metrics.decisions.with_label_values(&[&f.name]).get()))
            .collect();
        Ok(Summary {
            messages: metrics.received.get(),
            alerts: metrics.alerts.get(),
            decode_errors: metrics.decode_errors.get(),
            source_errors: metrics.source_errors.get(),
            decisions,
            dead_letters: dead_letters + metrics.decode_errors.get(),
            elapsed: started.elapsed(),
            eval_us,
            total_us,
        })
    }
}

fn finish(tracker: &Tracker, metrics: &Metrics, key: &PartKey, offset: i64, read_at: Instant, h: &mut Histogram<u64>) {
    tracker.ack(key, offset);
    metrics.in_flight.dec();
    let total = read_at.elapsed();
    metrics.stage.with_label_values(&["total"]).observe(total.as_secs_f64());
    h.saturating_record(total.as_micros() as u64);
}
