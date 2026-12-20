use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub source: SourceConfig,
    #[serde(default)]
    pub engine: EngineConfig,
    #[serde(default)]
    pub catalogs: Vec<CatalogConfig>,
    pub filters: Vec<FilterConfig>,
    pub sinks: Vec<SinkConfig>,
    #[serde(default)]
    pub delivery: DeliveryConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum SourceConfig {
    File {
        paths: Vec<PathBuf>,
        /// Alerts per second; 0 replays as fast as the pipeline accepts.
        #[serde(default)]
        rate: f64,
        /// Resume point for backfills. Without it every run starts from the beginning.
        checkpoint: Option<PathBuf>,
    },
    Kafka {
        brokers: String,
        topics: Vec<String>,
        group_id: String,
        schema_registry: Option<String>,
        /// Extra librdkafka settings, e.g. security.protocol, sasl.username.
        #[serde(default)]
        properties: BTreeMap<String, String>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    /// Decode/eval workers; 0 means one per CPU.
    #[serde(default)]
    pub workers: usize,
    #[serde(default = "default_queue")]
    pub queue: usize,
    #[serde(default = "default_sink_tasks")]
    pub sink_tasks: usize,
    #[serde(default = "default_commit_interval", with = "humantime_serde")]
    pub commit_interval: Duration,
    /// Optional registry for Confluent-framed file payloads; Kafka sources set it on the source.
    pub schema_registry: Option<String>,
}

fn default_queue() -> usize {
    4096
}
fn default_sink_tasks() -> usize {
    8
}
fn default_commit_interval() -> Duration {
    Duration::from_secs(1)
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            workers: 0,
            queue: default_queue(),
            sink_tasks: default_sink_tasks(),
            commit_interval: default_commit_interval(),
            schema_registry: None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    pub name: String,
    pub path: PathBuf,
    #[serde(default = "default_radius")]
    pub radius_arcsec: f64,
}

fn default_radius() -> f64 {
    2.0
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilterConfig {
    pub name: String,
    pub when: String,
    pub sinks: Vec<String>,
    /// Extra survey fields copied into each decision, e.g. `raw.drb`.
    #[serde(default)]
    pub fields: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum SinkConfig {
    /// JSON lines to a file, or stdout when the path is `-`.
    Jsonl {
        name: String,
        path: PathBuf,
        #[serde(default)]
        fsync: bool,
    },
    Webhook {
        name: String,
        url: String,
        #[serde(default = "default_timeout", with = "humantime_serde")]
        timeout: Duration,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
    Kafka {
        name: String,
        brokers: String,
        topic: String,
        #[serde(default)]
        properties: BTreeMap<String, String>,
    },
}

impl SinkConfig {
    pub fn name(&self) -> &str {
        match self {
            SinkConfig::Jsonl { name, .. } | SinkConfig::Webhook { name, .. } | SinkConfig::Kafka { name, .. } => name,
        }
    }
}

fn default_timeout() -> Duration {
    Duration::from_secs(5)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryConfig {
    /// How long one delivery may keep retrying before it goes to the dead-letter file.
    #[serde(default = "default_budget", with = "humantime_serde")]
    pub retry_budget: Duration,
    #[serde(default = "default_dead_letter")]
    pub dead_letter: PathBuf,
}

fn default_budget() -> Duration {
    Duration::from_secs(120)
}
fn default_dead_letter() -> PathBuf {
    PathBuf::from("state/dead_letter.jsonl")
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        DeliveryConfig {
            retry_budget: default_budget(),
            dead_letter: default_dead_letter(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    /// Address for /metrics, /healthz and /readyz; empty disables the server.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// `/readyz` reports degraded after this long without an upstream message.
    #[serde(default = "default_silence", with = "humantime_serde")]
    pub silence_alarm: Duration,
}

fn default_listen() -> String {
    "127.0.0.1:9898".into()
}
fn default_silence() -> Duration {
    Duration::from_secs(300)
}

impl Default for MetricsConfig {
    fn default() -> Self {
        MetricsConfig {
            listen: default_listen(),
            silence_alarm: default_silence(),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let text = expand_env(&text).with_context(|| format!("reading {}", path.display()))?;
        let mut cfg: Config = toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        cfg.resolve_paths(path.parent().unwrap_or(Path::new(".")));
        cfg.validate()?;
        Ok(cfg)
    }

    /// Relative paths in the file are relative to the config file, not the working directory.
    fn resolve_paths(&mut self, base: &Path) {
        let fix = |p: &mut PathBuf| {
            if p.is_relative() && p.as_os_str() != "-" {
                *p = base.join(&*p);
            }
        };
        if let SourceConfig::File { paths, checkpoint, .. } = &mut self.source {
            paths.iter_mut().for_each(fix);
            checkpoint.as_mut().map(fix);
        }
        self.catalogs.iter_mut().for_each(|c| fix(&mut c.path));
        for s in &mut self.sinks {
            if let SinkConfig::Jsonl { path, .. } = s {
                fix(path);
            }
        }
        fix(&mut self.delivery.dead_letter);
    }

    fn validate(&self) -> Result<()> {
        let mut names = std::collections::HashSet::new();
        for s in &self.sinks {
            if !names.insert(s.name()) {
                bail!("duplicate sink name `{}`", s.name());
            }
        }
        let mut filters = std::collections::HashSet::new();
        for f in &self.filters {
            if !filters.insert(f.name.as_str()) {
                bail!("duplicate filter name `{}`", f.name);
            }
            if f.sinks.is_empty() {
                bail!("filter `{}` has no sinks", f.name);
            }
            for s in &f.sinks {
                if !names.contains(s.as_str()) {
                    bail!("filter `{}` uses unknown sink `{s}`", f.name);
                }
            }
        }
        if self.filters.is_empty() {
            bail!("no filters configured");
        }
        Ok(())
    }
}

/// Replaces `${NAME}` with the environment variable, so passwords and tokens stay out of config files.
fn expand_env(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("${") {
        out.push_str(&rest[..i]);
        let len = rest[i..].find('}').context("unclosed `${` in config")?;
        let name = &rest[i + 2..i + len];
        out.push_str(&std::env::var(name).with_context(|| format!("environment variable `{name}` is not set"))?);
        rest = &rest[i + len + 1..];
    }
    out.push_str(rest);
    Ok(out)
}
