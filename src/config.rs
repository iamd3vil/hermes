use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub relay: RelayConfig,
    pub source: KafkaEndpoint,
    pub destination: KafkaEndpoint,
    pub topics: Vec<TopicMapping>,
}

#[derive(Debug, Deserialize)]
pub struct KafkaEndpoint {
    pub bootstrap_servers: String,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct TopicMapping {
    pub name: Option<String>,
    pub source_topic: String,
    pub destination_topic: String,
    pub initial_offset: InitialOffset,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(untagged)]
pub enum InitialOffset {
    Named(InitialOffsetKeyword),
    Absolute(i64),
}

#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum InitialOffsetKeyword {
    Earliest,
    Latest,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RelayConfig {
    #[serde(default = "default_offset_file")]
    pub offset_file: PathBuf,
    #[serde(default = "default_flush_offsets_every_ms")]
    pub flush_offsets_every_ms: u64,
    #[serde(default = "default_max_in_flight_per_partition")]
    pub max_in_flight_per_partition: usize,
    #[serde(default = "default_max_in_flight_bytes")]
    pub max_in_flight_bytes: usize,
    #[serde(default = "default_client_id")]
    pub client_id: String,
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    #[serde(default = "default_metadata_timeout_ms")]
    pub metadata_timeout_ms: u64,
    #[serde(default = "default_queue_timeout_ms")]
    pub queue_timeout_ms: u64,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            offset_file: default_offset_file(),
            flush_offsets_every_ms: default_flush_offsets_every_ms(),
            max_in_flight_per_partition: default_max_in_flight_per_partition(),
            max_in_flight_bytes: default_max_in_flight_bytes(),
            client_id: default_client_id(),
            retry_backoff_ms: default_retry_backoff_ms(),
            metadata_timeout_ms: default_metadata_timeout_ms(),
            queue_timeout_ms: default_queue_timeout_ms(),
        }
    }
}

impl AppConfig {
    pub async fn load(config_path: impl AsRef<Path>) -> Result<Self> {
        let config_path = config_path.as_ref();
        let config_text = tokio::fs::read_to_string(config_path)
            .await
            .with_context(|| format!("failed to read config file {}", config_path.display()))?;

        let mut config: AppConfig = toml::from_str(&config_text)
            .with_context(|| format!("failed to parse config file {}", config_path.display()))?;

        config.resolve_relative_paths(config_path)?;
        config.validate()?;

        Ok(config)
    }

    pub fn retry_backoff(&self) -> Duration {
        Duration::from_millis(self.relay.retry_backoff_ms)
    }

    pub fn metadata_timeout(&self) -> Duration {
        Duration::from_millis(self.relay.metadata_timeout_ms)
    }

    pub fn offset_flush_interval(&self) -> Duration {
        Duration::from_millis(self.relay.flush_offsets_every_ms)
    }

    fn resolve_relative_paths(&mut self, config_path: &Path) -> Result<()> {
        let config_dir = config_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));

        if self.relay.offset_file.is_relative() {
            self.relay.offset_file = config_dir.join(&self.relay.offset_file);
        }

        Ok(())
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.topics.is_empty(),
            "config must contain at least one topic mapping"
        );
        ensure!(
            self.relay.flush_offsets_every_ms > 0,
            "relay.flush_offsets_every_ms must be greater than 0"
        );
        ensure!(
            self.relay.max_in_flight_per_partition > 0,
            "relay.max_in_flight_per_partition must be greater than 0"
        );
        ensure!(
            self.relay.max_in_flight_bytes > 0,
            "relay.max_in_flight_bytes must be greater than 0"
        );
        ensure!(
            self.relay.max_in_flight_bytes <= u32::MAX as usize,
            "relay.max_in_flight_bytes must be <= {}",
            u32::MAX
        );

        let mut mapping_ids = BTreeSet::new();
        for mapping in &self.topics {
            ensure!(
                !mapping.source_topic.trim().is_empty(),
                "source_topic cannot be empty"
            );
            ensure!(
                !mapping.destination_topic.trim().is_empty(),
                "destination_topic cannot be empty"
            );

            let mapping_id = mapping.mapping_id();
            ensure!(
                mapping_ids.insert(mapping_id.clone()),
                "duplicate topic mapping id `{mapping_id}`; set a unique `name` per mapping"
            );

            if let InitialOffset::Absolute(offset) = mapping.initial_offset {
                ensure!(offset >= 0, "absolute initial offsets must be >= 0");
            }
        }

        Ok(())
    }
}

impl TopicMapping {
    pub fn mapping_id(&self) -> String {
        self.name
            .clone()
            .unwrap_or_else(|| format!("{}__to__{}", self.source_topic, self.destination_topic))
    }

    pub fn sanitized_mapping_id(&self) -> String {
        sanitize_identifier(&self.mapping_id())
    }
}

impl InitialOffset {
    pub fn describe(&self) -> String {
        match self {
            Self::Named(InitialOffsetKeyword::Earliest) => "earliest".to_string(),
            Self::Named(InitialOffsetKeyword::Latest) => "latest".to_string(),
            Self::Absolute(offset) => offset.to_string(),
        }
    }

    pub fn to_rdkafka_offset(&self) -> rdkafka::Offset {
        match self {
            Self::Named(InitialOffsetKeyword::Earliest) => rdkafka::Offset::Beginning,
            Self::Named(InitialOffsetKeyword::Latest) => rdkafka::Offset::End,
            Self::Absolute(offset) => rdkafka::Offset::Offset(*offset),
        }
    }
}

pub fn synthetic_group_id(client_id: &str, mapping: &TopicMapping, partition: i32) -> String {
    format!(
        "{}-{}-p{}",
        sanitize_identifier(client_id),
        mapping.sanitized_mapping_id(),
        partition
    )
}

fn sanitize_identifier(value: &str) -> String {
    let sanitized: String = value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
                ch
            } else {
                '-'
            }
        })
        .collect();

    if sanitized.trim_matches('-').is_empty() {
        "hermes".to_string()
    } else {
        sanitized
    }
}

fn default_offset_file() -> PathBuf {
    PathBuf::from("offsets.json")
}

fn default_client_id() -> String {
    "hermes".to_string()
}

fn default_max_in_flight_per_partition() -> usize {
    1024
}

fn default_max_in_flight_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_flush_offsets_every_ms() -> u64 {
    5_000
}

fn default_retry_backoff_ms() -> u64 {
    1_000
}

fn default_metadata_timeout_ms() -> u64 {
    10_000
}

fn default_queue_timeout_ms() -> u64 {
    30_000
}
