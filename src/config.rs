use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;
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
    #[serde(skip)]
    mapping_id: String,
    #[serde(skip)]
    sanitized_mapping_id: String,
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
    #[serde(default = "default_metrics_enabled")]
    pub metrics_enabled: bool,
    #[serde(default = "default_metrics_bind")]
    pub metrics_bind: String,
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
            metrics_enabled: default_metrics_enabled(),
            metrics_bind: default_metrics_bind(),
        }
    }
}

impl RelayConfig {
    /// Parsed admin bind address, or `None` if metrics are disabled.
    pub fn metrics_socket_addr(&self) -> Result<Option<SocketAddr>> {
        if !self.metrics_enabled || self.metrics_bind.trim().is_empty() {
            return Ok(None);
        }
        let addr: SocketAddr = self
            .metrics_bind
            .parse()
            .with_context(|| format!("invalid relay.metrics_bind `{}`", self.metrics_bind))?;
        Ok(Some(addr))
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

        config.populate_topic_mapping_ids();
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
        // Validates that `metrics_bind` parses if metrics are enabled.
        let _ = self.relay.metrics_socket_addr()?;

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
                mapping_ids.insert(mapping_id.to_owned()),
                "duplicate topic mapping id `{mapping_id}`; set a unique `name` per mapping"
            );

            if let InitialOffset::Absolute(offset) = &mapping.initial_offset {
                ensure!(*offset >= 0, "absolute initial offsets must be >= 0");
            }
        }

        Ok(())
    }

    fn populate_topic_mapping_ids(&mut self) {
        for mapping in &mut self.topics {
            mapping.populate_ids();
        }
    }
}

impl TopicMapping {
    pub fn mapping_id(&self) -> &str {
        &self.mapping_id
    }

    pub fn sanitized_mapping_id(&self) -> &str {
        &self.sanitized_mapping_id
    }

    fn populate_ids(&mut self) {
        self.mapping_id = self
            .name
            .clone()
            .unwrap_or_else(|| format!("{}__to__{}", self.source_topic, self.destination_topic));
        self.sanitized_mapping_id = sanitize_identifier(&self.mapping_id);
    }
}

impl fmt::Display for InitialOffset {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Named(InitialOffsetKeyword::Earliest) => formatter.write_str("earliest"),
            Self::Named(InitialOffsetKeyword::Latest) => formatter.write_str("latest"),
            Self::Absolute(offset) => write!(formatter, "{offset}"),
        }
    }
}

impl InitialOffset {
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
    let mut sanitized = String::with_capacity(value.len());
    let mut has_non_dash = false;

    for ch in value.chars() {
        let sanitized_ch = if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            ch
        } else {
            '-'
        };

        has_non_dash |= sanitized_ch != '-';
        sanitized.push(sanitized_ch);
    }

    if has_non_dash {
        sanitized
    } else {
        "hermes".to_string()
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

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_bind() -> String {
    "127.0.0.1:9464".to_string()
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    use rdkafka::Offset;

    use super::{
        AppConfig, InitialOffset, InitialOffsetKeyword, KafkaEndpoint, RelayConfig, TopicMapping,
        synthetic_group_id,
    };

    #[tokio::test]
    async fn load_resolves_relative_offset_path_and_populates_mapping_ids() {
        let dir = unique_test_dir("config-load");
        std::fs::create_dir_all(&dir).unwrap();

        let config_path = dir.join("hermes.toml");
        std::fs::write(
            &config_path,
            r#"
[relay]
offset_file = "state/offsets.json"

[source]
bootstrap_servers = "source:9092"

[destination]
bootstrap_servers = "destination:9092"

[[topics]]
source_topic = "orders.raw"
destination_topic = "orders.relayed"
initial_offset = "earliest"
"#,
        )
        .unwrap();

        let config = AppConfig::load(&config_path).await.unwrap();

        assert_eq!(
            config.relay.offset_file,
            dir.join(Path::new("state/offsets.json"))
        );
        assert_eq!(config.topics[0].mapping_id(), "orders.raw__to__orders.relayed");
        assert_eq!(
            config.topics[0].sanitized_mapping_id(),
            "orders.raw__to__orders.relayed"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_rejects_duplicate_mapping_ids() {
        let mut config = sample_config(vec![
            TopicMapping {
                name: Some("shared".to_string()),
                source_topic: "orders-a".to_string(),
                destination_topic: "orders-out-a".to_string(),
                initial_offset: InitialOffset::Named(InitialOffsetKeyword::Earliest),
                mapping_id: String::new(),
                sanitized_mapping_id: String::new(),
            },
            TopicMapping {
                name: Some("shared".to_string()),
                source_topic: "orders-b".to_string(),
                destination_topic: "orders-out-b".to_string(),
                initial_offset: InitialOffset::Named(InitialOffsetKeyword::Latest),
                mapping_id: String::new(),
                sanitized_mapping_id: String::new(),
            },
        ]);

        config.populate_topic_mapping_ids();
        let error = config.validate().unwrap_err().to_string();

        assert!(error.contains("duplicate topic mapping id `shared`"));
    }

    #[test]
    fn initial_offset_and_group_id_helpers_use_expected_values() {
        assert_eq!(InitialOffset::Named(InitialOffsetKeyword::Latest).to_string(), "latest");
        assert_eq!(InitialOffset::Absolute(42).to_string(), "42");
        assert!(matches!(
            InitialOffset::Named(InitialOffsetKeyword::Earliest).to_rdkafka_offset(),
            Offset::Beginning
        ));
        assert!(matches!(
            InitialOffset::Absolute(42).to_rdkafka_offset(),
            Offset::Offset(42)
        ));

        let mut mapping = TopicMapping {
            name: Some("payments/incoming".to_string()),
            source_topic: "ignored-source".to_string(),
            destination_topic: "ignored-destination".to_string(),
            initial_offset: InitialOffset::Named(InitialOffsetKeyword::Earliest),
            mapping_id: String::new(),
            sanitized_mapping_id: String::new(),
        };
        mapping.populate_ids();

        assert_eq!(mapping.sanitized_mapping_id(), "payments-incoming");
        assert_eq!(
            synthetic_group_id("relay worker", &mapping, 7),
            "relay-worker-payments-incoming-p7"
        );
    }

    fn sample_config(topics: Vec<TopicMapping>) -> AppConfig {
        AppConfig {
            relay: RelayConfig::default(),
            source: KafkaEndpoint {
                bootstrap_servers: "source:9092".to_string(),
                properties: Default::default(),
            },
            destination: KafkaEndpoint {
                bootstrap_servers: "destination:9092".to_string(),
                properties: Default::default(),
            },
            topics,
        }
    }

    fn unique_test_dir(prefix: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("hermes-{prefix}-{}-{unique}", std::process::id()))
    }
}
