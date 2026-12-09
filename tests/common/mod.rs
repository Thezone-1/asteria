#![allow(dead_code)]

use std::path::Path;

use apache_avro::types::{Record, Value};
use apache_avro::{Schema, Writer};

pub const ZTF_SCHEMA: &str = r#"
{"type": "record", "name": "alert", "namespace": "test.ztf", "fields": [
  {"name": "objectId", "type": "string"},
  {"name": "candid", "type": "long"},
  {"name": "candidate", "type": {"type": "record", "name": "candidate", "fields": [
    {"name": "jd", "type": "double"},
    {"name": "fid", "type": "int"},
    {"name": "ra", "type": "double"},
    {"name": "dec", "type": "double"},
    {"name": "magpsf", "type": "float"},
    {"name": "sigmapsf", "type": "float"},
    {"name": "isdiffpos", "type": "string"},
    {"name": "rb", "type": "float"},
    {"name": "drb", "type": ["null", "float"], "default": null},
    {"name": "ssdistnr", "type": "float"},
    {"name": "sgscore1", "type": "float"},
    {"name": "distpsnr1", "type": "float"},
    {"name": "ndethist", "type": "int"}
  ]}},
  {"name": "prv_candidates", "type": ["null", {"type": "array", "items": {"type": "record", "name": "prv", "fields": [
    {"name": "jd", "type": "double"},
    {"name": "fid", "type": "int"},
    {"name": "magpsf", "type": ["null", "float"], "default": null},
    {"name": "isdiffpos", "type": ["null", "string"], "default": null}
  ]}}], "default": null}
]}"#;

/// A ZTF-like alert. `history` holds (days before now, mag or None for an upper limit), all in r.
pub struct Ztf {
    pub candid: i64,
    pub object: String,
    pub ra: f64,
    pub dec: f64,
    pub mag: f32,
    pub positive: bool,
    pub drb: Option<f32>,
    pub history: Vec<(f64, Option<f32>)>,
}

impl Ztf {
    pub fn new(candid: i64) -> Ztf {
        Ztf {
            candid,
            object: format!("ZTF26test{candid}"),
            ra: 150.0 + (candid % 100) as f64 * 0.01,
            dec: 20.0,
            mag: 18.0,
            positive: true,
            drb: Some(0.99),
            history: vec![(1.0, Some(18.5)), (2.0, Some(19.0)), (5.0, None)],
        }
    }

    pub fn value(&self, schema: &Schema) -> Value {
        const JD: f64 = 2_461_382.5;
        let Schema::Record(rs) = schema else { unreachable!() };
        let cand_schema = &rs.fields[2].schema;
        let mut cand = Record::new(cand_schema).unwrap();
        cand.put("jd", JD);
        cand.put("fid", 2);
        cand.put("ra", self.ra);
        cand.put("dec", self.dec);
        cand.put("magpsf", self.mag);
        cand.put("sigmapsf", 0.05f32);
        cand.put("isdiffpos", if self.positive { "t" } else { "f" });
        cand.put("rb", 0.9f32);
        cand.put(
            "drb",
            match self.drb {
                Some(v) => Value::Union(1, Box::new(Value::Float(v))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        );
        cand.put("ssdistnr", -999.0f32);
        cand.put("sgscore1", 0.1f32);
        cand.put("distpsnr1", 5.0f32);
        cand.put("ndethist", self.history.len() as i32);
        let prv: Vec<Value> = self
            .history
            .iter()
            .map(|(dt, mag)| {
                Value::Record(vec![
                    ("jd".into(), Value::Double(JD - dt)),
                    ("fid".into(), Value::Int(2)),
                    (
                        "magpsf".into(),
                        match mag {
                            Some(m) => Value::Union(1, Box::new(Value::Float(*m))),
                            None => Value::Union(0, Box::new(Value::Null)),
                        },
                    ),
                    (
                        "isdiffpos".into(),
                        match mag {
                            Some(_) => Value::Union(1, Box::new(Value::String("t".into()))),
                            None => Value::Union(0, Box::new(Value::Null)),
                        },
                    ),
                ])
            })
            .collect();
        Value::Record(vec![
            ("objectId".into(), Value::String(self.object.clone())),
            ("candid".into(), Value::Long(self.candid)),
            ("candidate".into(), cand.into()),
            ("prv_candidates".into(), Value::Union(1, Box::new(Value::Array(prv)))),
        ])
    }

    /// One Avro container file holding this alert, the way ZTF ships each alert.
    pub fn container(&self) -> Vec<u8> {
        let schema = Schema::parse_str(ZTF_SCHEMA).unwrap();
        let mut w = Writer::new(&schema, Vec::new()).unwrap();
        w.append_value_ref(&self.value(&schema)).unwrap();
        w.into_inner().unwrap()
    }
}

/// Writes a ZTF-style nightly archive: a gzipped tar of one-alert container files.
pub fn write_night(path: &Path, alerts: &[Ztf]) {
    let file = std::fs::File::create(path).unwrap();
    let gz = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
    let mut tar = tar::Builder::new(gz);
    for a in alerts {
        let bytes = a.container();
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, format!("{}.avro", a.candid), bytes.as_slice())
            .unwrap();
    }
    tar.into_inner().unwrap().finish().unwrap();
}
