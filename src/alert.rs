use anyhow::{Context, Result, bail};
use apache_avro::types::Value;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Survey {
    Ztf,
    Rubin,
}

impl Survey {
    pub fn as_str(self) -> &'static str {
        match self {
            Survey::Ztf => "ztf",
            Survey::Rubin => "rubin",
        }
    }
}

/// One past measurement carried inside the alert packet.
#[derive(Debug, Clone)]
pub struct Point {
    pub mjd: f64,
    pub band: String,
    pub mag: Option<f64>,
    /// True for a positive detection; false for upper limits, forced photometry and negative diffs.
    pub detection: bool,
}

/// Survey-agnostic view of one alert. The decoded record is kept so filters can reach any field.
#[derive(Debug)]
pub struct Alert {
    pub survey: Survey,
    pub alert_id: i64,
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    pub mjd: f64,
    pub band: String,
    pub mag: Option<f64>,
    pub mag_err: Option<f64>,
    pub flux: Option<f64>,
    pub flux_err: Option<f64>,
    pub positive: Option<bool>,
    pub reliability: Option<f64>,
    pub history: Vec<Point>,
    pub raw: Value,
}

impl Alert {
    pub fn from_value(raw: Value) -> Result<Alert> {
        match field(&raw, "candidate") {
            // Babamul republishes Rubin detections under `candidate`, next to ZTF-style fields.
            Some(c) if field(c, "diaSourceId").is_some() => rubin(raw, "candidate"),
            Some(_) => ztf(raw),
            None if field(&raw, "diaSource").is_some() => rubin(raw, "diaSource"),
            None => bail!("unknown alert layout: no `candidate` (ZTF) or `diaSource` (Rubin) record"),
        }
    }

    /// Looks a field up in the per-detection record first (`candidate`, or Rubin's `diaSource`),
    /// then at the top level of the packet.
    pub fn raw_field(&self, name: &str) -> Option<&Value> {
        field(&self.raw, "candidate")
            .or_else(|| field(&self.raw, "diaSource"))
            .and_then(|r| field(r, name))
            .or_else(|| field(&self.raw, name))
    }
}

/// AB magnitude of a flux in nanojansky.
pub fn njy_to_mag(flux: f64) -> Option<f64> {
    (flux > 0.0).then(|| 31.4 - 2.5 * flux.log10())
}

fn ztf(raw: Value) -> Result<Alert> {
    let cand = field(&raw, "candidate").context("ZTF alert without candidate")?;
    let num = |n: &str| field(cand, n).and_then(as_f64);
    let alert_id = field(&raw, "candid")
        .and_then(as_i64)
        .context("ZTF alert without candid")?;
    let object_id = field(&raw, "objectId")
        .and_then(as_str)
        .context("ZTF alert without objectId")?
        .to_string();
    let jd = num("jd").context("ZTF candidate without jd")?;
    let positive = field(cand, "isdiffpos").and_then(is_positive);
    let reliability = num("drb").or_else(|| num("rb"));

    Ok(Alert {
        survey: Survey::Ztf,
        alert_id,
        object_id,
        ra: num("ra").context("ZTF candidate without ra")?,
        dec: num("dec").context("ZTF candidate without dec")?,
        mjd: jd - 2_400_000.5,
        band: band(cand),
        mag: num("magpsf"),
        mag_err: num("sigmapsf"),
        flux: None,
        flux_err: None,
        positive,
        reliability,
        history: jd_history(&raw),
        raw,
    })
}

/// ZTF packets carry `prv_candidates` as magnitudes; Babamul sends them as flux in nJy and moves
/// upper limits to `prv_nondetections`.
fn jd_history(raw: &Value) -> Vec<Point> {
    let mut history = Vec::new();
    for list in ["prv_candidates", "prv_nondetections"] {
        let Some(Value::Array(prv)) = field(raw, list) else {
            continue;
        };
        for p in prv {
            let Some(jd) = field(p, "jd").and_then(as_f64) else {
                continue;
            };
            let (mag, detection) = match (
                field(p, "magpsf").and_then(as_f64),
                field(p, "psfFlux").and_then(as_f64),
            ) {
                (None, Some(f)) => (njy_to_mag(f.abs()), f > 0.0),
                (mag, _) => (
                    mag,
                    mag.is_some() && field(p, "isdiffpos").and_then(is_positive) == Some(true),
                ),
            };
            history.push(Point {
                mjd: jd - 2_400_000.5,
                band: band(p),
                mag,
                detection,
            });
        }
    }
    history
}

fn band(record: &Value) -> String {
    match field(record, "fid").and_then(as_i64) {
        Some(fid) => ztf_band(Some(fid)),
        None => field(record, "band").and_then(as_str).unwrap_or("?").to_string(),
    }
}

fn is_positive(v: &Value) -> Option<bool> {
    match unwrap_union(v) {
        Value::Boolean(b) => Some(*b),
        other => as_str(other).map(|s| matches!(s, "t" | "1")),
    }
}

fn ztf_band(fid: Option<i64>) -> String {
    match fid {
        Some(1) => "g",
        Some(2) => "r",
        Some(3) => "i",
        _ => "?",
    }
    .to_string()
}

fn rubin(raw: Value, record: &str) -> Result<Alert> {
    let src = field(&raw, record).with_context(|| format!("Rubin alert without {record}"))?;
    let num = |n: &str| field(src, n).and_then(as_f64);
    let alert_id = field(&raw, "diaSourceId")
        .or_else(|| field(src, "diaSourceId"))
        .and_then(as_i64)
        .context("Rubin alert without diaSourceId")?;
    let object_id = field(src, "diaObjectId")
        .and_then(as_i64)
        .map(|id| format!("dia:{id}"))
        .or_else(|| field(src, "ssObjectId").and_then(as_i64).map(|id| format!("ss:{id}")))
        .unwrap_or_else(|| format!("src:{alert_id}"));
    let flux = num("psfFlux");

    let mut history = jd_history(&raw);
    if let Some(Value::Array(prv)) = field(&raw, "prvDiaSources") {
        for p in prv {
            let Some(mjd) = field(p, "midpointMjdTai").and_then(as_f64) else {
                continue;
            };
            let f = field(p, "psfFlux").and_then(as_f64);
            history.push(Point {
                mjd,
                band: field(p, "band").and_then(as_str).unwrap_or("?").to_string(),
                mag: f.and_then(njy_to_mag),
                detection: f.is_some_and(|f| f > 0.0),
            });
        }
    }
    if let Some(Value::Array(forced)) = field(&raw, "prvDiaForcedSources") {
        for p in forced {
            let Some(mjd) = field(p, "midpointMjdTai").and_then(as_f64) else {
                continue;
            };
            history.push(Point {
                mjd,
                band: field(p, "band").and_then(as_str).unwrap_or("?").to_string(),
                mag: field(p, "psfFlux").and_then(as_f64).and_then(njy_to_mag),
                detection: false,
            });
        }
    }

    Ok(Alert {
        survey: Survey::Rubin,
        alert_id,
        object_id,
        ra: num("ra").context("Rubin diaSource without ra")?,
        dec: num("dec").context("Rubin diaSource without dec")?,
        mjd: num("midpointMjdTai").context("Rubin diaSource without midpointMjdTai")?,
        band: field(src, "band").and_then(as_str).unwrap_or("?").to_string(),
        mag: flux.and_then(|f| njy_to_mag(f.abs())),
        mag_err: match (flux, num("psfFluxErr")) {
            (Some(f), Some(e)) if f != 0.0 => Some(1.0857 * e / f.abs()),
            _ => None,
        },
        flux,
        flux_err: num("psfFluxErr"),
        positive: flux.map(|f| f > 0.0),
        reliability: num("reliability"),
        history,
        raw,
    })
}

pub fn unwrap_union(v: &Value) -> &Value {
    match v {
        Value::Union(_, inner) => unwrap_union(inner),
        other => other,
    }
}

pub fn field<'a>(record: &'a Value, name: &str) -> Option<&'a Value> {
    match unwrap_union(record) {
        Value::Record(fields) => fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| unwrap_union(v))
            .filter(|v| !matches!(v, Value::Null)),
        _ => None,
    }
}

pub fn as_f64(v: &Value) -> Option<f64> {
    match unwrap_union(v) {
        Value::Int(i) => Some(*i as f64),
        Value::Long(i) => Some(*i as f64),
        Value::Float(f) => Some(*f as f64).filter(|f| f.is_finite()),
        Value::Double(f) => Some(*f).filter(|f| f.is_finite()),
        _ => None,
    }
}

pub fn as_i64(v: &Value) -> Option<i64> {
    match unwrap_union(v) {
        Value::Int(i) => Some(*i as i64),
        Value::Long(i) => Some(*i),
        _ => None,
    }
}

pub fn as_str(v: &Value) -> Option<&str> {
    match unwrap_union(v) {
        Value::String(s) | Value::Enum(_, s) => Some(s),
        _ => None,
    }
}

/// JSON view of a scalar Avro value; containers and bytes are left out.
pub fn scalar_json(v: &Value) -> serde_json::Value {
    use serde_json::Value as J;
    match unwrap_union(v) {
        Value::Boolean(b) => J::Bool(*b),
        Value::String(s) | Value::Enum(_, s) => J::String(s.clone()),
        other => as_i64(other)
            .map(J::from)
            .or_else(|| as_f64(other).map(J::from))
            .unwrap_or(J::Null),
    }
}
