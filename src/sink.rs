use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::json;

use crate::config::SinkConfig;
use crate::engine::{Decision, now_ms};

pub enum SinkKind {
    Jsonl {
        out: Mutex<Box<dyn Write + Send>>,
        file: Option<File>,
        fsync: bool,
    },
    Webhook {
        client: reqwest::Client,
        url: String,
        headers: Vec<(String, String)>,
    },
    Kafka {
        producer: FutureProducer,
        topic: String,
    },
}

pub struct Sink {
    pub name: String,
    pub kind: SinkKind,
    /// Set after a delivery used up its whole retry budget. While set, deliveries get one attempt,
    /// so a dead endpoint costs one try per decision instead of the budget, and does not hold the
    /// sink tasks that every other sink also needs.
    down: AtomicBool,
}

/// Whether a failed delivery is worth retrying.
pub struct DeliveryError {
    pub retryable: bool,
    pub error: anyhow::Error,
}

impl<E: Into<anyhow::Error>> From<E> for DeliveryError {
    fn from(e: E) -> Self {
        DeliveryError {
            retryable: true,
            error: e.into(),
        }
    }
}

impl Sink {
    pub fn from_config(cfg: &SinkConfig) -> Result<Sink> {
        let kind = match cfg {
            SinkConfig::Jsonl { path, fsync, .. } => {
                if path.as_os_str() == "-" {
                    SinkKind::Jsonl {
                        out: Mutex::new(Box::new(std::io::stdout())),
                        file: None,
                        fsync: false,
                    }
                } else {
                    let file = open_append(path)?;
                    let writer = BufWriter::new(file.try_clone()?);
                    SinkKind::Jsonl {
                        out: Mutex::new(Box::new(writer)),
                        file: Some(file),
                        fsync: *fsync,
                    }
                }
            }
            SinkConfig::Webhook {
                url, timeout, headers, ..
            } => SinkKind::Webhook {
                client: reqwest::Client::builder().timeout(*timeout).build()?,
                url: url.clone(),
                headers: headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            },
            SinkConfig::Kafka {
                brokers,
                topic,
                properties,
                ..
            } => {
                let mut c = ClientConfig::new();
                c.set("bootstrap.servers", brokers)
                    .set("enable.idempotence", "true")
                    .set("acks", "all")
                    .set("compression.type", "lz4");
                for (k, v) in properties {
                    c.set(k, v);
                }
                SinkKind::Kafka {
                    producer: c.create()?,
                    topic: topic.clone(),
                }
            }
        };
        Ok(Sink {
            name: cfg.name().to_string(),
            kind,
            down: AtomicBool::new(false),
        })
    }

    pub async fn deliver(&self, d: &Decision, body: &[u8]) -> Result<(), DeliveryError> {
        match &self.kind {
            SinkKind::Jsonl { out, file, fsync } => {
                let mut w = out.lock().unwrap();
                w.write_all(body)?;
                w.write_all(b"\n")?;
                w.flush()?;
                if *fsync && let Some(f) = file {
                    f.sync_data()?;
                }
                Ok(())
            }
            SinkKind::Webhook { client, url, headers } => {
                let mut req = client
                    .post(url)
                    .header("content-type", "application/json")
                    .header("idempotency-key", &d.id)
                    .body(body.to_vec());
                for (k, v) in headers {
                    req = req.header(k, v);
                }
                let resp = req.send().await?;
                let status = resp.status();
                if status.is_success() {
                    return Ok(());
                }
                let retryable = status.is_server_error() || status.as_u16() == 408 || status.as_u16() == 429;
                Err(DeliveryError {
                    retryable,
                    error: anyhow::anyhow!("webhook returned {status}"),
                })
            }
            SinkKind::Kafka { producer, topic } => {
                let record = FutureRecord::to(topic).key(&d.id).payload(body);
                producer
                    .send(record, Duration::from_secs(10))
                    .await
                    .map_err(|(e, _)| DeliveryError {
                        retryable: true,
                        error: e.into(),
                    })?;
                Ok(())
            }
        }
    }

    /// Retries until the budget runs out. Returns the last error if it never got through.
    pub async fn deliver_with_retry(
        &self,
        d: &Decision,
        body: &[u8],
        budget: Duration,
        on_retry: impl Fn(),
    ) -> Result<(), anyhow::Error> {
        let start = Instant::now();
        let mut backoff = Duration::from_millis(100);
        let down = self.down.load(Ordering::Relaxed);
        loop {
            match self.deliver(d, body).await {
                Ok(()) => {
                    if down && self.down.swap(false, Ordering::Relaxed) {
                        tracing::info!(sink = %self.name, "sink is delivering again, retries back on");
                    }
                    return Ok(());
                }
                Err(e) if !e.retryable => return Err(e.error),
                Err(e) if down || start.elapsed() + backoff > budget => {
                    if !self.down.swap(true, Ordering::Relaxed) {
                        tracing::warn!(sink = %self.name, "retry budget used up, one attempt per decision until it recovers");
                    }
                    return Err(e.error);
                }
                Err(e) => {
                    on_retry();
                    tracing::warn!(sink = %self.name, decision = %d.id, error = format!("{:#}", e.error), "delivery failed, retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    }
}

/// Durable record of everything the pipeline could not deliver or decode. Nothing is dropped
/// without a line here.
pub struct DeadLetter {
    out: Mutex<BufWriter<File>>,
    file: File,
}

impl DeadLetter {
    pub fn open(path: &Path) -> Result<DeadLetter> {
        let file = open_append(path)?;
        Ok(DeadLetter {
            out: Mutex::new(BufWriter::new(file.try_clone()?)),
            file,
        })
    }

    pub fn decode_failure(&self, position: &str, bytes: usize, error: &anyhow::Error) -> Result<()> {
        self.write(json!({
            "kind": "decode",
            "position": position,
            "payload_bytes": bytes,
            "error": format!("{error:#}"),
            "at_ms": now_ms(),
        }))
    }

    pub fn delivery_failure(&self, position: &str, sink: &str, d: &Decision, error: &anyhow::Error) -> Result<()> {
        self.write(json!({
            "kind": "delivery",
            "position": position,
            "sink": sink,
            "error": format!("{error:#}"),
            "decision": d,
            "at_ms": now_ms(),
        }))
    }

    fn write(&self, v: serde_json::Value) -> Result<()> {
        let mut w = self.out.lock().unwrap();
        serde_json::to_writer(&mut *w, &v)?;
        w.write_all(b"\n")?;
        w.flush()?;
        self.file.sync_data()?;
        Ok(())
    }
}

fn open_append(path: &Path) -> Result<File> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("opening {}", path.display()))
}
