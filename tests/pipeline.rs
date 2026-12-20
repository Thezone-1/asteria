mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use asteria::config::Config;
use asteria::pipeline::Pipeline;
use common::{Ztf, write_night};

fn night(dir: &Path, n: i64) -> Vec<Ztf> {
    let alerts: Vec<Ztf> = (0..n)
        .map(|i| {
            let mut z = Ztf::new(1000 + i);
            // Every third alert is a negative difference and must not match.
            z.positive = i % 3 != 0;
            z
        })
        .collect();
    write_night(&dir.join("night.tar.gz"), &alerts);
    alerts
}

fn config(dir: &Path, sink: &str) -> Config {
    let text = format!(
        r#"
[source]
type = "file"
paths = ["night.tar.gz"]
checkpoint = "state/checkpoint.json"

[engine]
workers = 4
queue = 16
commit_interval = "50ms"

[[filters]]
name = "riser"
when = "positive && rise_rate > 0.1"
sinks = ["out"]
fields = ["raw.drb"]

{sink}

[delivery]
retry_budget = "2s"
dead_letter = "state/dead.jsonl"

[metrics]
listen = ""
"#
    );
    let path = dir.join("asteria.toml");
    std::fs::write(&path, text).unwrap();
    Config::load(&path).unwrap()
}

const JSONL: &str = "[[sinks]]\nname = \"out\"\ntype = \"jsonl\"\npath = \"out.jsonl\"";

fn ids(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| {
            serde_json::from_str::<serde_json::Value>(l).unwrap()["id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

#[tokio::test]
async fn replays_a_night_and_writes_decisions() {
    let dir = tempfile::tempdir().unwrap();
    night(dir.path(), 300);
    let cfg = config(dir.path(), JSONL);
    let s = Pipeline::default().run(&cfg, None).await.unwrap();
    assert_eq!(s.messages, 300);
    assert_eq!(s.alerts, 300);
    assert_eq!(s.decisions["riser"], 200);
    let mut got = ids(&dir.path().join("out.jsonl"));
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 200);
    let first: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(dir.path().join("out.jsonl"))
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    assert!(first["fields"]["drb"].as_f64().unwrap() > 0.98);
    let ckpt: HashMap<String, i64> =
        serde_json::from_slice(&std::fs::read(dir.path().join("state/checkpoint.json")).unwrap()).unwrap();
    assert_eq!(ckpt.values().copied().collect::<Vec<_>>(), vec![300]);

    // A second run resumes after the end and decides nothing new.
    let s = Pipeline::default().run(&cfg, None).await.unwrap();
    assert_eq!(s.messages, 0);
    assert_eq!(ids(&dir.path().join("out.jsonl")).len(), 200);
}

#[tokio::test]
async fn stop_and_resume_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    night(dir.path(), 500);
    let cfg = config(dir.path(), JSONL);
    let first = Pipeline::default().run(&cfg, Some(137)).await.unwrap();
    assert_eq!(first.messages, 137);
    let second = Pipeline::default().run(&cfg, None).await.unwrap();
    assert_eq!(second.messages, 500 - 137);
    let mut got = ids(&dir.path().join("out.jsonl"));
    let total = got.len();
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 333, "every positive alert decided");
    assert_eq!(total, 333, "clean stop leaves no duplicates");
}

#[tokio::test]
async fn bad_payloads_go_to_dead_letter_and_are_committed() {
    let dir = tempfile::tempdir().unwrap();
    let file = std::fs::File::create(dir.path().join("night.tar.gz")).unwrap();
    let mut tar = tar::Builder::new(flate2::write::GzEncoder::new(file, flate2::Compression::fast()));
    for (i, body) in [Ztf::new(1).container(), b"not avro".to_vec(), Ztf::new(2).container()]
        .iter()
        .enumerate()
    {
        let mut h = tar::Header::new_gnu();
        h.set_size(body.len() as u64);
        h.set_cksum();
        tar.append_data(&mut h, format!("{i}.avro"), body.as_slice()).unwrap();
    }
    tar.into_inner().unwrap().finish().unwrap();
    let cfg = config(dir.path(), JSONL);
    let s = Pipeline::default().run(&cfg, None).await.unwrap();
    assert_eq!(s.decode_errors, 1);
    assert_eq!(ids(&dir.path().join("out.jsonl")).len(), 2);
    let dead = std::fs::read_to_string(dir.path().join("state/dead.jsonl")).unwrap();
    assert_eq!(dead.lines().count(), 1);
    assert!(dead.contains("\"kind\":\"decode\""));
}

async fn flaky_server(
    fail_first: usize,
    status: u16,
) -> (String, Arc<AtomicUsize>, Arc<std::sync::Mutex<Vec<String>>>) {
    use axum::http::{HeaderMap, StatusCode};
    let calls = Arc::new(AtomicUsize::new(0));
    let keys = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (c, k) = (calls.clone(), keys.clone());
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |headers: HeaderMap| {
            let (c, k) = (c.clone(), k.clone());
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst);
                if n < fail_first {
                    return StatusCode::from_u16(status).unwrap();
                }
                k.lock()
                    .unwrap()
                    .push(headers["idempotency-key"].to_str().unwrap().to_string());
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/hook"), calls, keys)
}

#[tokio::test]
async fn webhook_retries_through_outages() {
    let dir = tempfile::tempdir().unwrap();
    night(dir.path(), 30);
    let (url, _, keys) = flaky_server(5, 503).await;
    let sink = format!("[[sinks]]\nname = \"out\"\ntype = \"webhook\"\nurl = \"{url}\"");
    let s = Pipeline::default().run(&config(dir.path(), &sink), None).await.unwrap();
    assert_eq!(s.dead_letters, 0);
    let mut got = keys.lock().unwrap().clone();
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 20);
}

#[tokio::test]
async fn webhook_client_errors_are_dead_lettered_not_dropped() {
    let dir = tempfile::tempdir().unwrap();
    night(dir.path(), 30);
    let (url, calls, _) = flaky_server(usize::MAX, 400).await;
    let sink = format!("[[sinks]]\nname = \"out\"\ntype = \"webhook\"\nurl = \"{url}\"");
    let s = Pipeline::default().run(&config(dir.path(), &sink), None).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 20, "4xx is not retried");
    assert_eq!(s.dead_letters, 20);
    let dead = std::fs::read_to_string(dir.path().join("state/dead.jsonl")).unwrap();
    assert_eq!(dead.lines().filter(|l| l.contains("\"kind\":\"delivery\"")).count(), 20);
}

#[tokio::test]
async fn dead_webhook_costs_one_attempt_once_its_budget_is_spent() {
    let dir = tempfile::tempdir().unwrap();
    night(dir.path(), 300);
    let (url, calls, _) = flaky_server(usize::MAX, 503).await;
    let sink = format!("[[sinks]]\nname = \"out\"\ntype = \"webhook\"\nurl = \"{url}\"");
    let t0 = std::time::Instant::now();
    let s = Pipeline::default().run(&config(dir.path(), &sink), None).await.unwrap();
    assert_eq!(s.dead_letters, 200);
    // Without the breaker each decision would spend the 2 s budget: 200 / 8 sink tasks * 2 s.
    assert!(t0.elapsed().as_secs() < 10, "took {:?}", t0.elapsed());
    assert!(calls.load(Ordering::SeqCst) < 300);
}
