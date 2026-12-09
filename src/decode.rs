use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use apache_avro::Schema;
use apache_avro::types::Value;

const OCF_MAGIC: &[u8] = b"Obj\x01";
const CONFLUENT_MAGIC: u8 = 0;

/// Turns raw message bytes into Avro values. Handles Avro container files (ZTF sends one per
/// Kafka message) and the Confluent wire format (Rubin), whose schemas come from a registry.
pub struct Decoder {
    registry_url: Option<String>,
    http: reqwest::Client,
    schemas: RwLock<HashMap<u32, Arc<Schema>>>,
}

impl Decoder {
    pub fn new(registry_url: Option<String>) -> Self {
        Decoder {
            registry_url: registry_url.map(|u| u.trim_end_matches('/').to_string()),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client"),
            schemas: RwLock::new(HashMap::new()),
        }
    }

    /// Pre-loads a schema for an id, so tests and offline replays need no registry.
    pub fn register(&self, id: u32, schema: Schema) {
        self.schemas.write().unwrap().insert(id, Arc::new(schema));
    }

    pub async fn decode(&self, payload: &[u8]) -> Result<Vec<Value>> {
        if payload.starts_with(OCF_MAGIC) {
            return decode_container(payload);
        }
        if payload.len() > 5 && payload[0] == CONFLUENT_MAGIC {
            let id = u32::from_be_bytes(payload[1..5].try_into().unwrap());
            let schema = self.schema(id).await?;
            let mut body = &payload[5..];
            #[allow(deprecated)]
            let value = apache_avro::from_avro_datum(&schema, &mut body, None)
                .with_context(|| format!("decoding datum with schema id {id}"))?;
            return Ok(vec![value]);
        }
        bail!("unknown payload format (neither Avro container nor Confluent wire format)")
    }

    async fn schema(&self, id: u32) -> Result<Arc<Schema>> {
        if let Some(s) = self.schemas.read().unwrap().get(&id) {
            return Ok(s.clone());
        }
        let base = self
            .registry_url
            .as_deref()
            .with_context(|| format!("schema id {id} unknown and no schema registry configured"))?;
        #[derive(serde::Deserialize)]
        struct Resp {
            schema: String,
        }
        let resp: Resp = self
            .http
            .get(format!("{base}/schemas/ids/{id}"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let schema = Arc::new(Schema::parse_str(&resp.schema)?);
        self.schemas.write().unwrap().insert(id, schema.clone());
        tracing::info!(schema_id = id, "loaded schema from registry");
        Ok(schema)
    }
}

pub fn decode_container(bytes: &[u8]) -> Result<Vec<Value>> {
    apache_avro::Reader::new(bytes)?
        .map(|v| v.map_err(Into::into))
        .collect()
}
