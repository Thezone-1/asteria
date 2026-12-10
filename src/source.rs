use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::{ClientConfig, ClientContext, Message, Offset, Statistics, TopicPartitionList};

use crate::metrics::Metrics;
use crate::tracker::{PartKey, Tracker};

/// One message on its way through the pipeline.
pub struct Envelope {
    pub key: PartKey,
    pub offset: i64,
    pub payload: Vec<u8>,
    pub read_at: Instant,
}

impl Envelope {
    pub fn position(&self) -> String {
        format!("{}@{}", self.key, self.offset)
    }
}

/// Shared stop signal for the source.
#[derive(Clone, Default)]
pub struct Stop(Arc<AtomicBool>);

impl Stop {
    pub fn trigger(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
    pub async fn wait(&self) {
        while !self.is_set() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

// ---------------------------------------------------------------- files

/// Replays alerts from ZTF nightly `.tar.gz` archives, `.tar` files, single `.avro` files or
/// directories of those. Archives stream; nothing is extracted to disk.
pub struct FileSource {
    files: Vec<PathBuf>,
    rate: f64,
    checkpoint: Option<PathBuf>,
    resume: BTreeMap<String, i64>,
    max_messages: Option<u64>,
}

impl FileSource {
    pub fn new(paths: &[PathBuf], rate: f64, checkpoint: Option<PathBuf>, max_messages: Option<u64>) -> Result<Self> {
        let mut files = Vec::new();
        for p in paths {
            collect_files(p, &mut files)?;
        }
        let resume = match &checkpoint {
            Some(c) if c.exists() => serde_json::from_slice(&std::fs::read(c)?)
                .with_context(|| format!("reading checkpoint {}", c.display()))?,
            _ => BTreeMap::new(),
        };
        Ok(FileSource {
            files,
            rate,
            checkpoint,
            resume,
            max_messages,
        })
    }

    pub fn committer(&self) -> Committer {
        Committer::File {
            path: self.checkpoint.clone(),
            state: std::sync::Mutex::new(self.resume.clone()),
        }
    }

    /// Blocking; run it on its own thread. Returns when the files are done or `stop` is set.
    pub fn run(self, tx: flume::Sender<Envelope>, tracker: Arc<Tracker>, metrics: Arc<Metrics>, stop: Stop) {
        metrics.source_running.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let mut sent: u64 = 0;
        'files: for path in &self.files {
            let name: Arc<str> = path.display().to_string().into();
            let key = PartKey {
                topic: name.clone(),
                partition: 0,
            };
            let skip = self.resume.get(&*name).copied().unwrap_or(0);
            if skip > 0 {
                tracing::info!(file = %name, skip, "resuming from checkpoint");
            }
            let result = for_each_entry(path, |index, payload| {
                if stop.is_set() || self.max_messages.is_some_and(|m| sent >= m) {
                    return Ok(false);
                }
                if index < skip {
                    return Ok(true);
                }
                if self.rate > 0.0 {
                    let due = started + Duration::from_secs_f64(sent as f64 / self.rate);
                    if let Some(wait) = due.checked_duration_since(Instant::now()) {
                        std::thread::sleep(wait);
                    }
                }
                tracker.register(&key, index);
                metrics.mark_message();
                metrics.in_flight.inc();
                sent += 1;
                let env = Envelope {
                    key: key.clone(),
                    offset: index,
                    payload,
                    read_at: Instant::now(),
                };
                Ok(tx.send(env).is_ok())
            });
            if let Err(e) = result {
                metrics.source_errors.inc();
                tracing::error!(file = %name, error = format!("{e:#}"), "stopped reading file");
            }
            if stop.is_set() || self.max_messages.is_some_and(|m| sent >= m) {
                break 'files;
            }
        }
        metrics.source_running.store(false, Ordering::SeqCst);
        tracing::info!(messages = sent, "file source finished");
    }
}

fn collect_files(p: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    if p.is_dir() {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(p)?
            .map(|e| e.map(|e| e.path()))
            .collect::<Result<_, _>>()?;
        entries.sort();
        for e in entries {
            if e.is_dir() || is_input(&e) {
                collect_files(&e, out)?;
            }
        }
    } else if p.exists() {
        out.push(p.to_path_buf());
    } else {
        anyhow::bail!("input {} does not exist", p.display());
    }
    Ok(())
}

fn is_input(p: &Path) -> bool {
    let s = p.to_string_lossy();
    s.ends_with(".avro") || s.ends_with(".tar") || s.ends_with(".tar.gz") || s.ends_with(".tgz")
}

/// Calls `f(index, bytes)` for every `.avro` payload in the file, in order. `f` returns false to stop.
pub fn for_each_entry(path: &Path, mut f: impl FnMut(i64, Vec<u8>) -> Result<bool>) -> Result<()> {
    let s = path.to_string_lossy();
    let file = BufReader::with_capacity(1 << 20, File::open(path).with_context(|| format!("opening {s}"))?);
    if s.ends_with(".avro") {
        let mut buf = Vec::new();
        BufReader::new(file).read_to_end(&mut buf)?;
        f(0, buf)?;
        return Ok(());
    }
    let reader: Box<dyn Read> = if s.ends_with(".gz") || s.ends_with(".tgz") {
        Box::new(flate2::read::MultiGzDecoder::new(file))
    } else {
        Box::new(file)
    };
    let mut archive = tar::Archive::new(reader);
    let mut index = 0i64;
    for entry in archive.entries()? {
        let mut entry = entry.context("reading archive entry")?;
        if !entry.path()?.to_string_lossy().ends_with(".avro") {
            continue;
        }
        let mut buf = Vec::with_capacity(entry.size() as usize);
        entry.read_to_end(&mut buf).context("reading archive entry body")?;
        if !f(index, buf)? {
            return Ok(());
        }
        index += 1;
    }
    Ok(())
}

// ---------------------------------------------------------------- kafka

pub struct KafkaContext {
    tracker: Arc<Tracker>,
    metrics: Arc<Metrics>,
}

impl ClientContext for KafkaContext {
    fn stats(&self, stats: Statistics) {
        for (topic, t) in &stats.topics {
            for (p, part) in &t.partitions {
                if *p >= 0 && part.consumer_lag >= 0 {
                    self.metrics
                        .consumer_lag
                        .with_label_values(&[topic, &p.to_string()])
                        .set(part.consumer_lag);
                }
            }
        }
    }
}

impl ConsumerContext for KafkaContext {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let Rebalance::Revoke(tpl) = rebalance else { return };
        let keys: Vec<PartKey> = tpl
            .elements()
            .iter()
            .map(|e| PartKey {
                topic: e.topic().into(),
                partition: e.partition(),
            })
            .collect();
        let commits = self.tracker.revoke(&keys);
        if commits.is_empty() {
            return;
        }
        // Commit what is fully delivered before giving the partitions away. In-flight messages
        // will be read again by the next owner, which is why delivery is at-least-once.
        match offsets_tpl(&commits).and_then(|tpl| Ok(consumer.commit(&tpl, CommitMode::Sync)?)) {
            Ok(()) => tracing::info!(partitions = commits.len(), "committed on revoke"),
            Err(e) => tracing::warn!(error = %e, "commit on revoke failed"),
        }
    }
}

pub struct KafkaSource {
    consumer: Arc<StreamConsumer<KafkaContext>>,
    max_messages: Option<u64>,
}

impl KafkaSource {
    pub fn new(
        brokers: &str,
        topics: &[String],
        group_id: &str,
        properties: &BTreeMap<String, String>,
        tracker: Arc<Tracker>,
        metrics: Arc<Metrics>,
        max_messages: Option<u64>,
    ) -> Result<Self> {
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", brokers)
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set("max.poll.interval.ms", "600000")
            // A crashed consumer keeps its partitions until the session expires; librdkafka's
            // 45 s default stalls those partitions for that long.
            .set("session.timeout.ms", "10000")
            .set("heartbeat.interval.ms", "3000")
            .set("statistics.interval.ms", "5000");
        for (k, v) in properties {
            cfg.set(k, v);
        }
        let consumer: StreamConsumer<KafkaContext> = cfg.create_with_context(KafkaContext { tracker, metrics })?;
        let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
        consumer.subscribe(&topics)?;
        Ok(KafkaSource {
            consumer: Arc::new(consumer),
            max_messages,
        })
    }

    pub fn committer(&self) -> Committer {
        Committer::Kafka(self.consumer.clone())
    }

    pub async fn run(self, tx: flume::Sender<Envelope>, tracker: Arc<Tracker>, metrics: Arc<Metrics>, stop: Stop) {
        metrics.source_running.store(true, Ordering::SeqCst);
        let mut sent = 0u64;
        loop {
            if self.max_messages.is_some_and(|m| sent >= m) {
                break;
            }
            let msg = tokio::select! {
                _ = stop.wait() => break,
                m = self.consumer.recv() => m,
            };
            let msg = match msg {
                Ok(m) => m,
                Err(e) => {
                    metrics.source_errors.inc();
                    tracing::warn!(error = %e, "kafka receive error");
                    continue;
                }
            };
            let read_at = Instant::now();
            if let Some(ts) = msg.timestamp().to_millis() {
                let age = (crate::engine::now_ms() - ts) as f64 / 1000.0;
                metrics.alert_age.observe(age.max(0.0));
            }
            let key = PartKey {
                topic: msg.topic().into(),
                partition: msg.partition(),
            };
            tracker.register(&key, msg.offset());
            metrics.mark_message();
            metrics.in_flight.inc();
            sent += 1;
            let env = Envelope {
                key,
                offset: msg.offset(),
                payload: msg.payload().unwrap_or_default().to_vec(),
                read_at,
            };
            if tx.send_async(env).await.is_err() {
                break;
            }
        }
        metrics.source_running.store(false, Ordering::SeqCst);
    }
}

fn offsets_tpl(commits: &[(PartKey, i64)]) -> Result<TopicPartitionList> {
    let mut tpl = TopicPartitionList::new();
    for (k, next) in commits {
        tpl.add_partition_offset(&k.topic, k.partition, Offset::Offset(*next))?;
    }
    Ok(tpl)
}

// ---------------------------------------------------------------- commits

/// Persists commit points: Kafka consumer-group offsets, or a JSON checkpoint for file replays.
pub enum Committer {
    Kafka(Arc<StreamConsumer<KafkaContext>>),
    File {
        path: Option<PathBuf>,
        state: std::sync::Mutex<BTreeMap<String, i64>>,
    },
}

impl Committer {
    pub fn commit(&self, commits: &[(PartKey, i64)], sync: bool) -> Result<()> {
        if commits.is_empty() {
            return Ok(());
        }
        match self {
            Committer::Kafka(c) => {
                let mode = if sync { CommitMode::Sync } else { CommitMode::Async };
                c.commit(&offsets_tpl(commits)?, mode)?;
            }
            Committer::File { path, state } => {
                let mut state = state.lock().unwrap();
                for (k, next) in commits {
                    state.insert(k.topic.to_string(), *next);
                }
                if let Some(path) = path {
                    if let Some(dir) = path.parent() {
                        std::fs::create_dir_all(dir)?;
                    }
                    let tmp = path.with_extension("tmp");
                    std::fs::write(&tmp, serde_json::to_vec_pretty(&*state)?)?;
                    std::fs::rename(&tmp, path)?;
                }
            }
        }
        Ok(())
    }
}
