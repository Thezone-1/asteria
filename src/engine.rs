use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::Serialize;

use crate::alert::{Alert, Survey, scalar_json};
use crate::config::Config;
use crate::decode::Decoder;
use crate::expr::{Ctx, Expr};
use crate::features::Features;
use crate::xmatch::{Catalog, Match};

pub struct Filter {
    pub name: String,
    pub expr: Expr,
    pub sinks: Vec<usize>,
    pub fields: Vec<String>,
}

/// Decodes payloads, builds the alert view and runs every filter. Holds no per-alert state, so
/// any number of workers can share one engine.
pub struct Engine {
    pub decoder: Decoder,
    pub catalogs: Vec<Catalog>,
    pub filters: Vec<Filter>,
}

#[derive(Debug, Serialize)]
pub struct Decision {
    /// Stable across replays: `<filter>:<survey>:<alert_id>`. Consumers dedupe on it.
    pub id: String,
    pub filter: String,
    pub survey: Survey,
    pub alert_id: i64,
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    pub mjd: f64,
    pub band: String,
    pub mag: Option<f64>,
    pub reliability: Option<f64>,
    pub features: Features,
    pub xmatch: Vec<Match>,
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    pub fields: serde_json::Map<String, serde_json::Value>,
    pub source: String,
    pub decided_at_ms: i64,
}

/// What the engine made of one payload; a container file may hold several alerts.
pub struct Evaluated {
    pub alerts: usize,
    /// Each decision with its JSON body and the indices of the sinks it goes to.
    pub decisions: Vec<(Decision, Vec<u8>, Vec<usize>)>,
}

impl Engine {
    pub fn from_config(cfg: &Config) -> Result<Engine> {
        let mut catalogs = Vec::new();
        for c in &cfg.catalogs {
            let cat = Catalog::load(&c.name, &c.path, c.radius_arcsec)?;
            tracing::info!(catalog = %c.name, entries = cat.len(), "catalog loaded");
            catalogs.push(cat);
        }
        let names: Vec<String> = catalogs.iter().map(|c| c.name.clone()).collect();
        let sink_names: Vec<&str> = cfg.sinks.iter().map(|s| s.name()).collect();
        let filters = cfg
            .filters
            .iter()
            .map(|f| {
                let expr = Expr::parse(&f.when, &names).with_context(|| format!("filter `{}`", f.name))?;
                for field in &f.fields {
                    if !field.starts_with("raw.") {
                        anyhow::bail!("filter `{}`: extra field `{field}` must start with `raw.`", f.name);
                    }
                }
                Ok(Filter {
                    name: f.name.clone(),
                    expr,
                    sinks: f
                        .sinks
                        .iter()
                        .map(|s| sink_names.iter().position(|n| n == s).unwrap())
                        .collect(),
                    fields: f.fields.clone(),
                })
            })
            .collect::<Result<_>>()?;
        let registry = match &cfg.source {
            crate::config::SourceConfig::Kafka { schema_registry, .. } => schema_registry.clone(),
            _ => None,
        }
        .or_else(|| cfg.engine.schema_registry.clone());
        Ok(Engine {
            decoder: Decoder::new(registry),
            catalogs,
            filters,
        })
    }

    pub async fn process(&self, payload: &[u8], source: &str) -> Result<Evaluated> {
        let values = self.decoder.decode(payload).await?;
        let mut out = Evaluated {
            alerts: values.len(),
            decisions: Vec::new(),
        };
        for v in values {
            let alert = Alert::from_value(v)?;
            self.evaluate(&alert, source, &mut out.decisions)?;
        }
        Ok(out)
    }

    pub fn evaluate(&self, alert: &Alert, source: &str, out: &mut Vec<(Decision, Vec<u8>, Vec<usize>)>) -> Result<()> {
        let features = Features::compute(alert);
        let xmatch: Vec<Option<Match>> = self.catalogs.iter().map(|c| c.query(alert.ra, alert.dec)).collect();
        let ctx = Ctx {
            alert,
            features: &features,
            xmatch: &xmatch,
        };
        for f in &self.filters {
            if !f.expr.matches(&ctx) {
                continue;
            }
            let fields = f
                .fields
                .iter()
                .map(|name| {
                    let raw = name.trim_start_matches("raw.");
                    (
                        raw.to_string(),
                        alert.raw_field(raw).map(scalar_json).unwrap_or_default(),
                    )
                })
                .collect();
            let d = Decision {
                id: format!("{}:{}:{}", f.name, alert.survey.as_str(), alert.alert_id),
                filter: f.name.clone(),
                survey: alert.survey,
                alert_id: alert.alert_id,
                object_id: alert.object_id.clone(),
                ra: alert.ra,
                dec: alert.dec,
                mjd: alert.mjd,
                band: alert.band.clone(),
                mag: alert.mag,
                reliability: alert.reliability,
                features: features.clone(),
                xmatch: xmatch.iter().flatten().cloned().collect(),
                fields,
                source: source.to_string(),
                decided_at_ms: now_ms(),
            };
            let json = serde_json::to_vec(&d)?;
            out.push((d, json, f.sinks.clone()));
        }
        Ok(())
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
