use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use rdkafka::ClientConfig;
use rdkafka::ClientContext;
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer};

use asteria::alert::Alert;
use asteria::config::Config;
use asteria::decode::Decoder;
use asteria::engine::Engine;
use asteria::features::Features;
use asteria::pipeline::Pipeline;
use asteria::source::for_each_entry;

#[derive(Parser)]
#[command(
    name = "asteria",
    version,
    about = "Low-latency filtering and alerting on astronomical alert streams"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
    /// Log as JSON lines.
    #[arg(long, global = true)]
    json_logs: bool,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the pipeline described by a config file.
    Run {
        #[arg(short, long)]
        config: PathBuf,
        /// Stop after this many source messages (tests and partial replays).
        #[arg(long)]
        max_messages: Option<u64>,
    },
    /// Load the config, catalogs and filters, then exit.
    Check {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Print the normalized view and features of the first alerts in a file.
    Inspect {
        path: PathBuf,
        #[arg(short, default_value_t = 1)]
        n: usize,
    },
    /// Replay alert files into a Kafka topic at a set rate, to simulate a live stream.
    Produce {
        #[arg(long)]
        brokers: String,
        #[arg(long)]
        topic: String,
        /// Alerts per second; 0 means as fast as possible.
        #[arg(long, default_value_t = 0.0)]
        rate: f64,
        #[arg(long)]
        max_messages: Option<u64>,
        paths: Vec<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,rdkafka=warn".into());
    if cli.json_logs {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .init();
    }

    match cli.cmd {
        Cmd::Run { config, max_messages } => run(config, max_messages).await,
        Cmd::Check { config } => {
            let cfg = Config::load(&config)?;
            let engine = Engine::from_config(&cfg)?;
            println!(
                "ok: {} filters, {} catalogs, {} sinks",
                engine.filters.len(),
                engine.catalogs.len(),
                cfg.sinks.len()
            );
            Ok(())
        }
        Cmd::Inspect { path, n } => inspect(path, n).await,
        Cmd::Produce {
            brokers,
            topic,
            rate,
            max_messages,
            paths,
        } => produce(&brokers, &topic, rate, max_messages, &paths),
    }
}

async fn run(config: PathBuf, max_messages: Option<u64>) -> Result<()> {
    let cfg = Config::load(&config)?;
    let pipeline = Pipeline::default();

    if !cfg.metrics.listen.is_empty() {
        let (listen, m, t, alarm) = (
            cfg.metrics.listen.clone(),
            pipeline.metrics.clone(),
            pipeline.tracker.clone(),
            cfg.metrics.silence_alarm,
        );
        tokio::spawn(async move {
            if let Err(e) = asteria::server::serve(listen, m, t, alarm).await {
                tracing::error!(error = %e, "metrics server failed");
            }
        });
    }

    let stop = pipeline.stop.clone();
    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
        }
        tracing::info!("shutdown requested; draining in-flight work");
        stop.trigger();
    });

    let summary = pipeline.run(&cfg, max_messages).await?;
    eprintln!("\n{summary}");
    Ok(())
}

async fn inspect(path: PathBuf, n: usize) -> Result<()> {
    let decoder = Decoder::new(None);
    let mut payloads = Vec::new();
    for_each_entry(&path, |_, bytes| {
        payloads.push(bytes);
        Ok(payloads.len() < n)
    })?;
    for p in payloads {
        for v in decoder.decode(&p).await? {
            let a = Alert::from_value(v)?;
            let f = Features::compute(&a);
            let view = serde_json::json!({
                "survey": a.survey, "alert_id": a.alert_id, "object_id": a.object_id,
                "ra": a.ra, "dec": a.dec, "mjd": a.mjd, "band": a.band, "mag": a.mag,
                "positive": a.positive, "reliability": a.reliability,
                "history_points": a.history.len(), "features": f,
            });
            println!("{}", serde_json::to_string_pretty(&view)?);
        }
    }
    Ok(())
}

struct Counting {
    delivered: AtomicU64,
    failed: AtomicU64,
}

impl ClientContext for Counting {}
impl ProducerContext for Counting {
    type DeliveryOpaque = ();
    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        match result {
            Ok(_) => self.delivered.fetch_add(1, Ordering::Relaxed),
            Err((e, _)) => {
                tracing::error!(error = %e, "produce failed");
                self.failed.fetch_add(1, Ordering::Relaxed)
            }
        };
    }
}

fn produce(brokers: &str, topic: &str, rate: f64, max: Option<u64>, paths: &[PathBuf]) -> Result<()> {
    let producer: ThreadedProducer<Counting> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("enable.idempotence", "true")
        .set("linger.ms", "5")
        .create_with_context(Counting {
            delivered: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        })
        .context("creating producer")?;
    let producer = Arc::new(producer);
    let start = Instant::now();
    let mut sent = 0u64;
    for path in paths {
        let name = path
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        let result = for_each_entry(path, |index, payload| {
            if max.is_some_and(|m| sent >= m) {
                return Ok(false);
            }
            if rate > 0.0 {
                let due = start + Duration::from_secs_f64(sent as f64 / rate);
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
            }
            let key = format!("{name}:{index}");
            let mut record = BaseRecord::to(topic).key(&key).payload(&payload);
            loop {
                match producer.send(record) {
                    Ok(()) => break,
                    Err((
                        rdkafka::error::KafkaError::MessageProduction(rdkafka::types::RDKafkaErrorCode::QueueFull),
                        r,
                    )) => {
                        record = r;
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err((e, _)) => return Err(e.into()),
                }
            }
            sent += 1;
            if sent.is_multiple_of(10_000) {
                eprintln!("produced {sent} ({:.0}/s)", sent as f64 / start.elapsed().as_secs_f64());
            }
            Ok(true)
        });
        // A truncated archive still yields its readable alerts; they must be flushed, not lost.
        if let Err(e) = result {
            tracing::error!(file = %path.display(), error = format!("{e:#}"), "stopped reading file");
        }
    }
    producer.flush(Duration::from_secs(60))?;
    let ctx = producer.context();
    eprintln!(
        "produced {sent} in {:.1}s: delivered {}, failed {}",
        start.elapsed().as_secs_f64(),
        ctx.delivered.load(Ordering::Relaxed),
        ctx.failed.load(Ordering::Relaxed)
    );
    Ok(())
}
