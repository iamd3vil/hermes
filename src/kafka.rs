use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use rdkafka::Offset;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders, Timestamp};
use rdkafka::producer::FutureProducer;
use rdkafka::util::Timeout;

use crate::config::{AppConfig, KafkaEndpoint, TopicMapping, synthetic_group_id};
use crate::relay::TaskConfig;

pub(crate) fn build_metadata_consumer(
    endpoint: &KafkaEndpoint,
    group_id: &str,
) -> Result<BaseConsumer> {
    let mut client_config = base_client_config(&endpoint.bootstrap_servers);
    client_config.set("group.id", group_id);
    configure_manual_consumer(&mut client_config);
    apply_client_properties(&mut client_config, &endpoint.properties);

    client_config
        .create()
        .context("failed to create metadata consumer")
}

pub(crate) fn fetch_partition_count(
    consumer: &BaseConsumer,
    topic: &str,
    timeout: Duration,
) -> Result<i32> {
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

pub(crate) fn build_producer(config: &AppConfig) -> Result<FutureProducer> {
    let mut client_config = base_client_config(&config.destination.bootstrap_servers);
    client_config.set("client.id", &config.relay.client_id);

    let idempotence_enabled = config
        .destination
        .properties
        .get("enable.idempotence")
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));

    if !config.destination.properties.contains_key("acks") {
        client_config.set("acks", "all");
    }
    if !idempotence_enabled
        && !config
            .destination
            .properties
            .contains_key("max.in.flight.requests.per.connection")
    {
        client_config.set("max.in.flight.requests.per.connection", "1");
    }

    apply_client_properties(&mut client_config, &config.destination.properties);
    if client_config.get("linger.ms").is_none()
        && client_config.get("queue.buffering.max.ms").is_none()
    {
        client_config.set("linger.ms", "1");
    }

    client_config
        .create()
        .context("failed to create destination producer")
}

pub(crate) fn build_partition_consumer(
    config: &TaskConfig,
    mapping: &TopicMapping,
    partition: i32,
    start_offset: Offset,
) -> Result<StreamConsumer> {
    let mut client_config = base_client_config(&config.source_bootstrap_servers);
    client_config.set(
        "group.id",
        synthetic_group_id(&config.client_id, mapping, partition),
    );
    client_config.set(
        "client.id",
        synthetic_group_id(&config.client_id, mapping, partition),
    );
    configure_manual_consumer(&mut client_config);
    client_config.set("enable.partition.eof", "false");
    client_config.set("auto.offset.reset", "error");
    client_config.set("fetch.queue.backoff.ms", "10");
    apply_client_properties(&mut client_config, &config.source_properties);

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

pub(crate) fn estimate_message_size(message: &impl Message) -> u32 {
    let mut size = message.payload().map_or(0usize, |payload| payload.len())
        + message.key().map_or(0usize, |key| key.len())
        + 16;

    if let Some(headers) = message.headers() {
        for header in headers.iter() {
            size = size
                .saturating_add(header.key.len())
                .saturating_add(header.value.map_or(0, |value| value.len()));
        }
    }

    size.min(u32::MAX as usize) as u32
}

pub(crate) fn clone_headers(headers: &impl Headers) -> OwnedHeaders {
    let mut owned = OwnedHeaders::new_with_capacity(headers.count());
    for header in headers.iter() {
        owned = owned.insert(Header {
            key: header.key,
            value: header.value,
        });
    }
    owned
}

pub(crate) fn kafka_timestamp(timestamp: Timestamp) -> Option<i64> {
    match timestamp {
        Timestamp::NotAvailable => None,
        Timestamp::CreateTime(value) | Timestamp::LogAppendTime(value) => Some(value),
    }
}

fn base_client_config(bootstrap_servers: &str) -> ClientConfig {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", bootstrap_servers);
    client_config
}

fn configure_manual_consumer(client_config: &mut ClientConfig) {
    client_config.set("enable.auto.commit", "false");
    client_config.set("enable.auto.offset.store", "false");
}

fn apply_client_properties(
    client_config: &mut ClientConfig,
    properties: &BTreeMap<String, String>,
) {
    for (key, value) in properties {
        client_config.set(key, value);
    }
}
