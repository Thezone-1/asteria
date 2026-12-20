mod common;

use apache_avro::Schema;
use apache_avro::types::Value;
use asteria::alert::{Alert, Survey};
use asteria::config::Config;
use asteria::decode::Decoder;
use asteria::expr::{Ctx, Expr};
use asteria::features::{Features, galactic_latitude};
use asteria::tracker::{PartKey, Tracker};
use asteria::xmatch::{Catalog, angular_sep_deg};
use common::{ZTF_SCHEMA, Ztf};

fn alert(z: &Ztf) -> Alert {
    let schema = Schema::parse_str(ZTF_SCHEMA).unwrap();
    Alert::from_value(z.value(&schema)).unwrap()
}

fn eval(src: &str, a: &Alert, catalogs: &[Catalog]) -> bool {
    let names: Vec<String> = catalogs.iter().map(|c| c.name.clone()).collect();
    let f = Features::compute(a);
    let x: Vec<_> = catalogs.iter().map(|c| c.query(a.ra, a.dec)).collect();
    Expr::parse(src, &names).unwrap().matches(&Ctx {
        alert: a,
        features: &f,
        xmatch: &x,
    })
}

#[test]
fn ztf_alert_is_normalized() {
    let a = alert(&Ztf::new(42));
    assert_eq!(a.alert_id, 42);
    assert_eq!(a.band, "r");
    assert_eq!(a.positive, Some(true));
    assert!((a.reliability.unwrap() - 0.99).abs() < 1e-6);
    assert!((a.mjd - 61_382.0).abs() < 1e-9);
    assert_eq!(a.history.len(), 3);
    assert_eq!(a.history.iter().filter(|p| p.detection).count(), 2);
}

#[test]
fn features_from_history() {
    let a = alert(&Ztf::new(1));
    let f = Features::compute(&a);
    assert_eq!(f.ndet, 3);
    assert_eq!(f.days_since_first, Some(2.0));
    assert_eq!(f.days_since_prev, Some(1.0));
    assert_eq!(f.days_since_nondet, Some(5.0));
    assert!((f.rise_rate.unwrap() - 0.5).abs() < 1e-6, "18.5 -> 18.0 over one day");
    assert_eq!(f.peak_mag, Some(18.0));
}

#[test]
fn negative_diff_is_not_a_detection() {
    let mut z = Ztf::new(1);
    z.positive = false;
    let f = Features::compute(&alert(&z));
    assert_eq!(f.ndet, 2);
    assert_eq!(f.rise_rate, None);
}

#[test]
fn galactic_latitude_known_points() {
    assert!((galactic_latitude(192.859_48, 27.128_25) - 90.0).abs() < 1e-6);
    // Galactic centre, Sgr A*.
    assert!(galactic_latitude(266.4168, -29.0078).abs() < 0.1);
}

#[test]
fn expressions() {
    let a = alert(&Ztf::new(7));
    assert!(eval("positive && reliability >= 0.9 && mag < 18.5", &a, &[]));
    assert!(eval("rise_rate > 0.25 and ndet >= 2 and band == 'r'", &a, &[]));
    assert!(eval("!(mag > 19) || false", &a, &[]));
    assert!(eval("raw.ssdistnr < 0 && raw.isdiffpos == \"t\"", &a, &[]));
    assert!(eval("gal_b > -90 && dec >= -1e1", &a, &[]));
    assert!(
        !eval("raw.nosuchfield > 0 || raw.nosuchfield <= 0", &a, &[]),
        "missing compares false"
    );
    assert!(!eval("gr_color > 0 || gr_color <= 0", &a, &[]), "null compares false");
}

#[test]
fn expressions_reject_unknown_names() {
    assert!(Expr::parse("magnitude < 3", &[]).is_err());
    assert!(Expr::parse("xmatch.nope", &["stars".into()]).is_err());
    assert!(Expr::parse("mag < ", &[]).is_err());
    assert!(Expr::parse("(mag < 3", &[]).is_err());
    assert!(Expr::parse("mag < 3 )", &[]).is_err());
}

#[test]
fn crossmatch_in_expression() {
    let z = Ztf::new(3);
    let near = Catalog::from_rows("near", &[("hit", z.ra + 1.0 / 3600.0, z.dec, 2.0)]);
    let far = Catalog::from_rows("far", &[("miss", z.ra + 10.0 / 3600.0, z.dec, 2.0)]);
    let a = alert(&z);
    let cats = [near, far];
    assert!(eval("xmatch.near && xmatch.near.sep < 1.5 && !xmatch.far", &a, &cats));
}

#[test]
fn crossmatch_agrees_with_brute_force() {
    let mut seed = 12345u64;
    let mut rnd = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % 1_000_000) as f64 / 1_000_000.0
    };
    // Dense patch near the pole and near RA 0 to exercise wrap-around.
    let mut rows = Vec::new();
    let mut ids = Vec::new();
    for i in 0..5000 {
        ids.push(format!("s{i}"));
        let ra = (rnd() * 2.0 - 1.0 + 360.0) % 360.0;
        let dec = if i % 2 == 0 { 89.0 + rnd() } else { rnd() * 2.0 - 1.0 };
        rows.push((ra, dec, 30.0 + rnd() * 60.0));
    }
    let named: Vec<(&str, f64, f64, f64)> = rows
        .iter()
        .zip(&ids)
        .map(|(&(ra, dec, r), id)| (id.as_str(), ra, dec, r))
        .collect();
    let cat = Catalog::from_rows("c", &named);
    for _ in 0..2000 {
        let ra = (rnd() * 2.0 - 1.0 + 360.0) % 360.0;
        let dec = if rnd() < 0.5 { 89.0 + rnd() } else { rnd() * 2.0 - 1.0 };
        let brute = named
            .iter()
            .filter(|(_, r, d, rad)| angular_sep_deg(ra, dec, *r, *d) * 3600.0 <= *rad)
            .count();
        let got = cat.query(ra, dec).map_or(0, |m| m.count as usize);
        assert_eq!(got, brute, "at ({ra}, {dec})");
    }
}

#[test]
fn tracker_commits_only_completed_prefix() {
    let t = Tracker::default();
    let k = PartKey {
        topic: "t".into(),
        partition: 0,
    };
    for off in [10, 11, 15, 16] {
        t.register(&k, off); // gap 12..15 as after compaction
    }
    t.ack(&k, 15);
    assert!(t.take_commits().is_empty());
    t.ack(&k, 10);
    assert_eq!(t.take_commits(), vec![(k.clone(), 11)]);
    t.ack(&k, 16);
    t.ack(&k, 11);
    assert_eq!(t.take_commits(), vec![(k.clone(), 17)]);
    assert!(t.take_commits().is_empty());
    assert_eq!(t.in_flight(), 0);
}

#[test]
fn tracker_revoke_forgets_partition() {
    let t = Tracker::default();
    let k = PartKey {
        topic: "t".into(),
        partition: 3,
    };
    t.register(&k, 0);
    t.register(&k, 1);
    t.ack(&k, 0);
    assert_eq!(t.revoke(std::slice::from_ref(&k)), vec![(k.clone(), 1)]);
    t.ack(&k, 1);
    assert!(t.take_commits().is_empty());
    assert_eq!(t.in_flight(), 0);
}

#[tokio::test]
async fn decodes_container_and_confluent_wire() {
    let z = Ztf::new(99);
    let d = Decoder::new(None);
    let values = d.decode(&z.container()).await.unwrap();
    assert_eq!(values.len(), 1);

    let schema = Schema::parse_str(ZTF_SCHEMA).unwrap();
    let mut framed = vec![0u8];
    framed.extend_from_slice(&1102u32.to_be_bytes());
    #[allow(deprecated)]
    framed.extend(apache_avro::to_avro_datum(&schema, z.value(&schema)).unwrap());
    assert!(
        d.decode(&framed).await.is_err(),
        "unknown schema id without a registry must fail"
    );
    d.register(1102, schema);
    let values = d.decode(&framed).await.unwrap();
    assert_eq!(
        Alert::from_value(values.into_iter().next().unwrap()).unwrap().alert_id,
        99
    );

    assert!(d.decode(b"garbage").await.is_err());
}

const JD: f64 = 2_461_382.5;

fn njy(mag: f64) -> Value {
    Value::Double(10f64.powf((31.4 - mag) / 2.5))
}

fn band(b: &str) -> Value {
    Value::Enum(0, b.into())
}

fn babamul_history() -> Vec<(String, Value)> {
    let det = |dt: f64, mag: f64| {
        Value::Record(vec![
            ("jd".into(), Value::Double(JD - dt)),
            ("psfFlux".into(), njy(mag)),
            ("psfFluxErr".into(), Value::Double(100.0)),
            ("band".into(), band("r")),
        ])
    };
    let limit = Value::Record(vec![
        ("jd".into(), Value::Double(JD - 5.0)),
        ("psfFluxErr".into(), Value::Double(100.0)),
        ("band".into(), band("r")),
    ]);
    vec![
        (
            "prv_candidates".into(),
            Value::Array(vec![det(1.0, 18.5), det(2.0, 19.0)]),
        ),
        ("prv_nondetections".into(), Value::Array(vec![limit])),
    ]
}

#[test]
fn babamul_ztf_alert_matches_ztf() {
    let cand = Value::Record(vec![
        ("jd".into(), Value::Double(JD)),
        ("fid".into(), Value::Int(2)),
        ("ra".into(), Value::Double(150.0)),
        ("dec".into(), Value::Double(20.0)),
        ("magpsf".into(), Value::Float(18.0)),
        ("isdiffpos".into(), Value::Boolean(true)),
        ("drb".into(), Value::Union(1, Box::new(Value::Float(0.99)))),
        ("band".into(), band("r")),
    ]);
    let mut fields = vec![
        ("candid".into(), Value::Long(1)),
        ("objectId".into(), Value::String("ZTF26babamul".into())),
        ("candidate".into(), cand),
    ];
    fields.extend(babamul_history());
    let a = Alert::from_value(Value::Record(fields)).unwrap();
    assert_eq!(a.positive, Some(true));
    let f = Features::compute(&a);
    assert_eq!(f.ndet, 3);
    assert_eq!(f.days_since_nondet, Some(5.0));
    assert!((f.rise_rate.unwrap() - 0.5).abs() < 1e-6);
}

#[test]
fn babamul_lsst_alert_is_rubin() {
    let cand = Value::Record(vec![
        ("diaSourceId".into(), Value::Long(77)),
        ("diaObjectId".into(), Value::Union(1, Box::new(Value::Long(5)))),
        ("midpointMjdTai".into(), Value::Double(JD - 2_400_000.5)),
        ("ra".into(), Value::Double(150.0)),
        ("dec".into(), Value::Double(20.0)),
        ("psfFlux".into(), Value::Union(1, Box::new(njy(18.0)))),
        ("psfFluxErr".into(), Value::Union(1, Box::new(Value::Double(100.0)))),
        ("reliability".into(), Value::Union(1, Box::new(Value::Float(0.9)))),
        ("band".into(), Value::Union(1, Box::new(band("r")))),
        ("jd".into(), Value::Double(JD)),
        ("magpsf".into(), Value::Float(18.0)),
        ("isdiffpos".into(), Value::Boolean(true)),
    ]);
    let mut fields = vec![
        ("candid".into(), Value::Long(77)),
        ("objectId".into(), Value::String("lsst-5".into())),
        ("candidate".into(), cand),
    ];
    fields.extend(babamul_history());
    let a = Alert::from_value(Value::Record(fields)).unwrap();
    assert_eq!(a.survey, Survey::Rubin);
    assert_eq!((a.alert_id, a.object_id.as_str(), a.band.as_str()), (77, "dia:5", "r"));
    assert!(a.raw_field("reliability").is_some());
    let f = Features::compute(&a);
    assert_eq!(f.ndet, 3);
    assert!((f.rise_rate.unwrap() - 0.5).abs() < 1e-6);
}

#[test]
fn config_reads_secrets_from_env() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.toml");
    let text = r#"
[source]
type = "kafka"
brokers = "localhost:9092"
topics = ["t"]
group_id = "g"
properties = { "sasl.password" = "${ASTERIA_TEST_SECRET}" }

[[filters]]
name = "f"
when = "true"
sinks = ["out"]

[[sinks]]
name = "out"
type = "jsonl"
path = "out.jsonl"
"#;
    std::fs::write(&path, text).unwrap();
    let err = Config::load(&path).unwrap_err();
    assert!(format!("{err:#}").contains("ASTERIA_TEST_SECRET"));
    unsafe { std::env::set_var("ASTERIA_TEST_SECRET", "s3cret") };
    let cfg = format!("{:?}", Config::load(&path).unwrap());
    assert!(cfg.contains("s3cret") && !cfg.contains("${"));
}
