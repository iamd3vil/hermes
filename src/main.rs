mod config;
mod offsets;

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use config::{AppConfig, TopicMapping, synthetic_group_id};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, StreamExt};
use gumdrop::Options;
use offsets::OffsetStore;
use rdkafka::Offset;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders, OwnedMessage, Timestamp};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

const DEFAULT_CONFIG_PATH: &str = "hermes.toml";
type DeliveryFuture = BoxFuture<'static, Result<DeliveryOutcome>>;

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
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let offset_flush_task = spawn_offset_flush_task(
        offset_store.clone(),
        config.offset_flush_interval(),
        shutdown_rx.clone(),
    );
    let in_flight_bytes = std::sync::Arc::new(Semaphore::new(config.relay.max_in_flight_bytes));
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
            initial_offset = %mapping.initial_offset,
            "validated topic mapping"
        );

        for partition in 0..source_partition_count {
            let stored_offset = offset_store.get(mapping.mapping_id(), partition).await;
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
            let task_shutdown = shutdown_rx.clone();
            let task_in_flight_bytes = in_flight_bytes.clone();

            join_set.spawn(async move {
                run_partition_relay(
                    task_config,
                    task_mapping,
                    partition,
                    start_offset,
                    task_offsets,
                    task_producer,
                    task_shutdown,
                    task_in_flight_bytes,
                )
                .await
            });
        }
    }

    let shutdown_result = tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("received shutdown signal");
            Ok(())
        }
        task_result = join_set.join_next() => {
            match task_result {
                Some(Ok(Ok(()))) => {
                    Err(anyhow!("a relay task exited unexpectedly"))
                }
                Some(Ok(Err(err))) => {
                    Err(err.context("a relay task failed"))
                }
                Some(Err(err)) => {
                    Err(anyhow!(err).context("a relay task panicked or was cancelled"))
                }
                None => {
                    Err(anyhow!("no relay tasks were started"))
                }
            }
        }
    };

    let _ = shutdown_tx.send(true);
    let drain_result = drain_join_set(&mut join_set).await;

    if let Err(err) = offset_flush_task.await {
        error!(error = %err, "offset flush task failed during shutdown");
    }

    flush_offsets_on_exit(&offset_store).await;

    info!("shutting down relay");

    shutdown_result?;
    drain_result
}

async fn run_partition_relay(
    config: TaskConfig,
    mapping: TopicMapping,
    partition: i32,
    start_offset: Offset,
    offset_store: std::sync::Arc<OffsetStore>,
    producer: FutureProducer,
    mut shutdown: watch::Receiver<bool>,
    in_flight_bytes: std::sync::Arc<Semaphore>,
) -> Result<()> {
    let consumer = build_partition_consumer(&config, &mapping, partition, start_offset)?;
    let mapping_id = mapping.mapping_id();
    let relay_target = std::sync::Arc::new(RelayTarget::new(&mapping));
    let mut in_flight = FuturesOrdered::<DeliveryFuture>::new();
    let mut shutting_down = false;

    loop {
        while in_flight.len() >= config.max_in_flight_per_partition {
            drain_next_delivery(mapping_id, partition, &offset_store, &mut in_flight).await?;
        }

        if shutting_down {
            match in_flight.next().await {
                Some(outcome) => {
                    persist_delivery_outcome(mapping_id, partition, &offset_store, outcome?).await;
                    continue;
                }
                None => {
                    info!(mapping = %mapping_id, partition, "drained partition relay in-flight messages");
                    return Ok(());
                }
            }
        }

        tokio::select! {
            biased;

            shutdown_result = shutdown.changed() => {
                if shutdown_requested(shutdown_result, &shutdown) {
                    shutting_down = true;
                    info!(mapping = %mapping_id, partition, in_flight = in_flight.len(), "shutdown requested; draining in-flight messages");
                }
            }
            delivery_result = next_delivery_outcome(&mut in_flight), if !in_flight.is_empty() => {
                persist_delivery_outcome(mapping_id, partition, &offset_store, delivery_result?).await;
            }
            message = consumer.recv() => {
                let message = match message {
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

                let owned_message = message.detach();
                let permit = loop {
                    let acquire_permit = acquire_in_flight_bytes(
                        in_flight_bytes.clone(),
                        estimate_message_size(&owned_message),
                        config.max_in_flight_bytes,
                    );
                    tokio::pin!(acquire_permit);

                    tokio::select! {
                        biased;

                        shutdown_result = shutdown.changed() => {
                            if shutdown_requested(shutdown_result, &shutdown) {
                                shutting_down = true;
                                info!(mapping = %mapping_id, partition, in_flight = in_flight.len(), "shutdown requested while waiting for in-flight byte budget");
                                break None;
                            }
                        }
                        delivery_result = next_delivery_outcome(&mut in_flight), if !in_flight.is_empty() => {
                            persist_delivery_outcome(mapping_id, partition, &offset_store, delivery_result?).await;
                        }
                        permit_result = &mut acquire_permit => {
                            match permit_result {
                                Ok(permit) => break Some(permit),
                                Err(_) => return Err(anyhow!("in-flight byte budget semaphore closed")),
                            }
                        }
                    }
                };

                if shutting_down {
                    continue;
                }

                in_flight.push_back(relay_message(
                    producer.clone(),
                    relay_target.clone(),
                    partition,
                    owned_message,
                    config.queue_timeout,
                    config.retry_backoff,
                    permit.expect("permit must exist when not shutting down"),
                    shutdown.clone(),
                ));
            }
        }
    }
}

fn relay_message(
    producer: FutureProducer,
    target: std::sync::Arc<RelayTarget>,
    partition: i32,
    message: OwnedMessage,
    queue_timeout: Timeout,
    retry_backoff: Duration,
    _byte_budget_permit: OwnedSemaphorePermit,
    mut shutdown: watch::Receiver<bool>,
) -> BoxFuture<'static, Result<DeliveryOutcome>> {
    async move {
        let mapping_id = target.mapping_id.as_str();
        let next_offset = message.offset() + 1;

        loop {
            if *shutdown.borrow() {
                info!(mapping = %mapping_id, source_partition = partition, source_offset = message.offset(), "shutdown interrupted in-flight produce before ack");
                return Ok(DeliveryOutcome::Cancelled);
            }

            let mut record =
                FutureRecord::<[u8], [u8]>::to(target.destination_topic.as_str()).partition(partition);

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

            let send_future = producer.send(record, queue_timeout);
            tokio::pin!(send_future);

            match tokio::select! {
                delivery_result = &mut send_future => Some(delivery_result),
                shutdown_result = shutdown.changed() => {
                    if shutdown_requested(shutdown_result, &shutdown) {
                        None
                    } else {
                        continue;
                    }
                }
            } {
                Some(Ok(delivery)) => {
                    info!(
                        mapping = %mapping_id,
                        source_partition = partition,
                        source_offset = message.offset(),
                        destination_partition = delivery.partition,
                        destination_offset = delivery.offset,
                        "relayed message"
                    );
                    return Ok(DeliveryOutcome::Acked(next_offset));
                }
                Some(Err((err, _owned_message))) => {
                    warn!(
                        mapping = %mapping_id,
                        partition,
                        offset = message.offset(),
                        error = %err,
                        "produce failed, retrying"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(retry_backoff) => {}
                        shutdown_result = shutdown.changed() => {
                            if shutdown_requested(shutdown_result, &shutdown) {
                                info!(mapping = %mapping_id, source_partition = partition, source_offset = message.offset(), "shutdown interrupted in-flight produce retry");
                                return Ok(DeliveryOutcome::Cancelled);
                            }
                        }
                    }
                }
                None => {
                    info!(mapping = %mapping_id, source_partition = partition, source_offset = message.offset(), "shutdown interrupted in-flight produce");
                    return Ok(DeliveryOutcome::Cancelled);
                }
            }
        }
    }
    .boxed()
}

async fn next_delivery_outcome(
    in_flight: &mut FuturesOrdered<DeliveryFuture>,
) -> Result<DeliveryOutcome> {
    match in_flight.next().await {
        Some(result) => result,
        None => Err(anyhow!("relay delivery queue unexpectedly ended")),
    }
}

async fn drain_next_delivery(
    mapping_id: &str,
    partition: i32,
    offset_store: &OffsetStore,
    in_flight: &mut FuturesOrdered<DeliveryFuture>,
) -> Result<()> {
    persist_delivery_outcome(
        mapping_id,
        partition,
        offset_store,
        next_delivery_outcome(in_flight).await?,
    )
    .await;
    Ok(())
}

async fn drain_join_set(join_set: &mut JoinSet<Result<()>>) -> Result<()> {
    let mut first_error = None;

    while let Some(task_result) = join_set.join_next().await {
        let task_error = match task_result {
            Ok(Ok(())) => None,
            Ok(Err(err)) => Some(err.context("a relay task failed during shutdown")),
            Err(err) => {
                Some(anyhow!(err).context("a relay task panicked or was cancelled during shutdown"))
            }
        };

        if first_error.is_none() {
            first_error = task_error;
        }
    }

    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

async fn acquire_in_flight_bytes(
    budget: std::sync::Arc<Semaphore>,
    message_size: u32,
    max_in_flight_bytes: u32,
) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
    let permits = message_size.max(1).min(max_in_flight_bytes);
    budget.acquire_many_owned(permits).await
}

async fn persist_delivery_outcome(
    mapping_id: &str,
    partition: i32,
    offset_store: &OffsetStore,
    outcome: DeliveryOutcome,
) {
    if let DeliveryOutcome::Acked(next_offset) = outcome {
        offset_store.set(mapping_id, partition, next_offset).await;
    }
}

fn estimate_message_size(message: &OwnedMessage) -> u32 {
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

fn build_metadata_consumer(
    endpoint: &config::KafkaEndpoint,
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
    let mut client_config = base_client_config(&config.source_bootstrap_servers);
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
    configure_manual_consumer(&mut client_config);
    client_config.set("enable.partition.eof", "false");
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

fn base_client_config(bootstrap_servers: &str) -> ClientConfig {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", bootstrap_servers);
    client_config
}

fn configure_manual_consumer(client_config: &mut ClientConfig) {
    client_config.set("enable.auto.commit", "false");
    client_config.set("enable.auto.offset.store", "false");
}

fn apply_client_properties(client_config: &mut ClientConfig, properties: &BTreeMap<String, String>) {
    for (key, value) in properties {
        client_config.set(key, value);
    }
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
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(flush_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(err) = offset_store.flush().await {
                        error!(error = %err, "failed to flush offsets");
                    }
                }
                shutdown_result = shutdown.changed() => {
                    if shutdown_requested(shutdown_result, &shutdown) {
                        break;
                    }
                }
            }
        }
    })
}

async fn flush_offsets_on_exit(offset_store: &OffsetStore) {
    if let Err(err) = offset_store.flush().await {
        error!(error = %err, "failed to flush offsets during shutdown");
    }
}

fn shutdown_requested(
    shutdown_result: std::result::Result<(), watch::error::RecvError>,
    shutdown: &watch::Receiver<bool>,
) -> bool {
    match shutdown_result {
        Ok(()) => *shutdown.borrow(),
        Err(_) => true,
    }
}

#[derive(Clone)]
struct TaskConfig {
    client_id: String,
    max_in_flight_per_partition: usize,
    max_in_flight_bytes: u32,
    source_bootstrap_servers: String,
    source_properties: std::collections::BTreeMap<String, String>,
    retry_backoff: Duration,
    queue_timeout: Timeout,
}

struct RelayTarget {
    mapping_id: String,
    destination_topic: String,
}

impl RelayTarget {
    fn new(mapping: &TopicMapping) -> Self {
        Self {
            mapping_id: mapping.mapping_id().to_owned(),
            destination_topic: mapping.destination_topic.clone(),
        }
    }
}

enum DeliveryOutcome {
    Acked(i64),
    Cancelled,
}

impl AppConfig {
    fn clone_for_task(&self) -> TaskConfig {
        TaskConfig {
            client_id: self.relay.client_id.clone(),
            max_in_flight_per_partition: self.relay.max_in_flight_per_partition,
            max_in_flight_bytes: self.relay.max_in_flight_bytes as u32,
            source_bootstrap_servers: self.source.bootstrap_servers.clone(),
            source_properties: self.source.properties.clone(),
            retry_backoff: self.retry_backoff(),
            queue_timeout: Timeout::After(Duration::from_millis(self.relay.queue_timeout_ms)),
        }
    }
}
