mod config;
mod offsets;

use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use config::{AppConfig, TopicMapping, synthetic_group_id};
use gumdrop::Options;
use offsets::OffsetStore;
use rdkafka::Offset;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Header, Headers, Message, OwnedHeaders, Timestamp};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

const DEFAULT_CONFIG_PATH: &str = "hermes.toml";

#[derive(Debug, Options)]
struct CliOptions {
    #[options(help = "show help information")]
    help: bool,

    #[options(help = "path to TOML config file")]
    config: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = CliOptions::parse_args_default_or_exit();
    init_tracing();

    let config_path = cli
        .config
        .unwrap_or_else(|| DEFAULT_CONFIG_PATH.to_string());
    let config = AppConfig::load(&config_path).await?;

    info!(config = %config_path, "loaded relay configuration");

    let offset_store = std::sync::Arc::new(OffsetStore::load(&config.relay.offset_file).await?);
    let offset_flush_task =
        spawn_offset_flush_task(offset_store.clone(), config.offset_flush_interval());
    let source_metadata_consumer = build_metadata_consumer(
        &config.source,
        &format!("{}-source-metadata", config.relay.client_id),
    )?;
    let destination_metadata_consumer = build_metadata_consumer(
        &config.destination,
        &format!("{}-destination-metadata", config.relay.client_id),
    )?;
    let producer = build_producer(&config)?;

    let mut join_set = JoinSet::new();

    for mapping in &config.topics {
        let source_partition_count = fetch_partition_count(
            &source_metadata_consumer,
            &mapping.source_topic,
            config.metadata_timeout(),
        )?;
        let destination_partition_count = fetch_partition_count(
            &destination_metadata_consumer,
            &mapping.destination_topic,
            config.metadata_timeout(),
        )?;

        ensure!(
            destination_partition_count >= source_partition_count,
            "destination topic {} has {} partitions but source topic {} has {}",
            mapping.destination_topic,
            destination_partition_count,
            mapping.source_topic,
            source_partition_count
        );

        info!(
            mapping = %mapping.mapping_id(),
            source_topic = %mapping.source_topic,
            destination_topic = %mapping.destination_topic,
            source_partitions = source_partition_count,
            destination_partitions = destination_partition_count,
            initial_offset = %mapping.initial_offset.describe(),
            "validated topic mapping"
        );

        for partition in 0..source_partition_count {
            let stored_offset = offset_store.get(&mapping.mapping_id(), partition).await;
            let start_offset = stored_offset
                .map(Offset::Offset)
                .unwrap_or_else(|| mapping.initial_offset.to_rdkafka_offset());

            info!(
                mapping = %mapping.mapping_id(),
                partition,
                start_offset = ?start_offset,
                stored_offset = ?stored_offset,
                "starting partition relay"
            );

            let task_config = config.clone_for_task();
            let task_mapping = mapping.clone();
            let task_offsets = offset_store.clone();
            let task_producer = producer.clone();

            join_set.spawn(async move {
                run_partition_relay(
                    task_config,
                    task_mapping,
                    partition,
                    start_offset,
                    task_offsets,
                    task_producer,
                )
                .await
            });
        }
    }

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("received shutdown signal");
        }
        task_result = join_set.join_next() => {
            match task_result {
                Some(Ok(Ok(()))) => {
                    return Err(anyhow!("a relay task exited unexpectedly"));
                }
                Some(Ok(Err(err))) => {
                    return Err(err.context("a relay task failed"));
                }
                Some(Err(err)) => {
                    return Err(anyhow!(err).context("a relay task panicked or was cancelled"));
                }
                None => {
                    return Err(anyhow!("no relay tasks were started"));
                }
            }
        }
    }

    offset_flush_task.abort();
    flush_offsets_on_exit(&offset_store).await;

    info!("shutting down relay");
    Ok(())
}

async fn run_partition_relay(
    config: TaskConfig,
    mapping: TopicMapping,
    partition: i32,
    start_offset: Offset,
    offset_store: std::sync::Arc<OffsetStore>,
    producer: FutureProducer,
) -> Result<()> {
    let consumer = build_partition_consumer(&config, &mapping, partition, start_offset)?;
    let mapping_id = mapping.mapping_id();

    loop {
        let message = match consumer.recv().await {
            Ok(message) => message,
            Err(err) => {
                warn!(
                    mapping = %mapping_id,
                    partition,
                    error = %err,
                    "consumer receive failed, retrying"
                );
                tokio::time::sleep(config.retry_backoff).await;
                continue;
            }
        };

        relay_message(
            &producer,
            &mapping,
            partition,
            &message,
            config.queue_timeout,
        )
        .await;

        let next_offset = message.offset() + 1;
        offset_store.set(&mapping_id, partition, next_offset).await;
    }
}

async fn relay_message(
    producer: &FutureProducer,
    mapping: &TopicMapping,
    partition: i32,
    message: &BorrowedMessage<'_>,
    queue_timeout: Timeout,
) {
    loop {
        let mut record =
            FutureRecord::<[u8], [u8]>::to(&mapping.destination_topic).partition(partition);

        if let Some(payload) = message.payload() {
            record = record.payload(payload);
        }
        if let Some(key) = message.key() {
            record = record.key(key);
        }
        if let Some(timestamp) = kafka_timestamp(message.timestamp()) {
            record = record.timestamp(timestamp);
        }
        if let Some(headers) = message.headers() {
            record = record.headers(clone_headers(headers));
        }

        match producer.send(record, queue_timeout).await {
            Ok(delivery) => {
                info!(
                    mapping = %mapping.mapping_id(),
                    source_partition = partition,
                    source_offset = message.offset(),
                    destination_partition = delivery.partition,
                    destination_offset = delivery.offset,
                    "relayed message"
                );
                return;
            }
            Err((err, _owned_message)) => {
                warn!(
                    mapping = %mapping.mapping_id(),
                    partition,
                    offset = message.offset(),
                    error = %err,
                    "produce failed, retrying"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

fn build_metadata_consumer(
    endpoint: &config::KafkaEndpoint,
    group_id: &str,
) -> Result<BaseConsumer> {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &endpoint.bootstrap_servers);
    client_config.set("group.id", group_id);
    client_config.set("enable.auto.commit", "false");
    client_config.set("enable.auto.offset.store", "false");

    for (key, value) in &endpoint.properties {
        client_config.set(key, value);
    }

    client_config
        .create()
        .context("failed to create metadata consumer")
}

fn fetch_partition_count(consumer: &BaseConsumer, topic: &str, timeout: Duration) -> Result<i32> {
    let metadata = consumer
        .fetch_metadata(Some(topic), Timeout::After(timeout))
        .with_context(|| format!("failed to fetch metadata for topic {topic}"))?;

    let topic_metadata = metadata
        .topics()
        .iter()
        .find(|candidate| candidate.name() == topic)
        .ok_or_else(|| anyhow!("topic {topic} not found in metadata response"))?;

    ensure!(
        topic_metadata.error().is_none(),
        "metadata error for topic {topic}: {:?}",
        topic_metadata.error()
    );

    let partition_count = topic_metadata.partitions().len() as i32;
    ensure!(partition_count > 0, "topic {topic} has no partitions");

    Ok(partition_count)
}

fn build_producer(config: &AppConfig) -> Result<FutureProducer> {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &config.destination.bootstrap_servers);
    client_config.set("client.id", &config.relay.client_id);

    if !config
        .destination
        .properties
        .contains_key("enable.idempotence")
    {
        client_config.set("enable.idempotence", "true");
    }
    if !config.destination.properties.contains_key("acks") {
        client_config.set("acks", "all");
    }

    for (key, value) in &config.destination.properties {
        client_config.set(key, value);
    }

    client_config
        .create()
        .context("failed to create destination producer")
}

fn build_partition_consumer(
    config: &TaskConfig,
    mapping: &TopicMapping,
    partition: i32,
    start_offset: Offset,
) -> Result<StreamConsumer> {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &config.source_bootstrap_servers);
    client_config.set(
        "group.id",
        synthetic_group_id(&config.client_id, mapping, partition),
    );
    client_config.set(
        "client.id",
        format!(
            "{}-{}-p{}",
            config.client_id,
            mapping.sanitized_mapping_id(),
            partition
        ),
    );
    client_config.set("enable.auto.commit", "false");
    client_config.set("enable.auto.offset.store", "false");
    client_config.set("enable.partition.eof", "false");

    for (key, value) in &config.source_properties {
        client_config.set(key, value);
    }

    let consumer: StreamConsumer = client_config.create().with_context(|| {
        format!(
            "failed to create consumer for {} partition {}",
            mapping.source_topic, partition
        )
    })?;

    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(&mapping.source_topic, partition, start_offset)
        .with_context(|| {
            format!(
                "failed to create assignment for {} partition {}",
                mapping.source_topic, partition
            )
        })?;

    consumer.assign(&assignment).with_context(|| {
        format!(
            "failed to assign {} partition {}",
            mapping.source_topic, partition
        )
    })?;

    Ok(consumer)
}

fn clone_headers(headers: &impl Headers) -> OwnedHeaders {
    let mut owned = OwnedHeaders::new_with_capacity(headers.count());
    for header in headers.iter() {
        owned = owned.insert(Header {
            key: header.key,
            value: header.value,
        });
    }
    owned
}

fn kafka_timestamp(timestamp: Timestamp) -> Option<i64> {
    match timestamp {
        Timestamp::NotAvailable => None,
        Timestamp::CreateTime(value) | Timestamp::LogAppendTime(value) => Some(value),
    }
}

fn init_tracing() {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_target(false)
        .compact()
        .init();
}

fn spawn_offset_flush_task(
    offset_store: std::sync::Arc<OffsetStore>,
    flush_interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(flush_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            ticker.tick().await;

            if let Err(err) = offset_store.flush().await {
                error!(error = %err, "failed to flush offsets");
            }
        }
    })
}

async fn flush_offsets_on_exit(offset_store: &OffsetStore) {
    if let Err(err) = offset_store.flush().await {
        error!(error = %err, "failed to flush offsets during shutdown");
    }
}

#[derive(Clone)]
struct TaskConfig {
    client_id: String,
    source_bootstrap_servers: String,
    source_properties: std::collections::BTreeMap<String, String>,
    retry_backoff: Duration,
    queue_timeout: Timeout,
}

impl AppConfig {
    fn clone_for_task(&self) -> TaskConfig {
        TaskConfig {
            client_id: self.relay.client_id.clone(),
            source_bootstrap_servers: self.source.bootstrap_servers.clone(),
            source_properties: self.source.properties.clone(),
            retry_backoff: self.retry_backoff(),
            queue_timeout: Timeout::After(Duration::from_millis(self.relay.queue_timeout_ms)),
        }
    }
}
