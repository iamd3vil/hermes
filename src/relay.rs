use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, StreamExt};
use rdkafka::Offset;
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tracing::{info, warn};

use crate::config::{AppConfig, TopicMapping};
use crate::kafka::{
    build_partition_consumer, clone_headers, estimate_message_size, kafka_timestamp,
};
use crate::offsets::OffsetStore;
use crate::shutdown::shutdown_requested;

type DeliveryFuture = BoxFuture<'static, Result<DeliveryOutcome>>;

#[derive(Clone)]
pub(crate) struct TaskConfig {
    pub(crate) client_id: String,
    pub(crate) max_in_flight_per_partition: usize,
    pub(crate) max_in_flight_bytes: u32,
    pub(crate) source_bootstrap_servers: String,
    pub(crate) source_properties: BTreeMap<String, String>,
    pub(crate) failover_consecutive_errors: u32,
    pub(crate) source_has_backup: bool,
    pub(crate) destination_has_backup: bool,
    pub(crate) retry_backoff: Duration,
    pub(crate) queue_timeout: Timeout,
}

impl TaskConfig {
    pub(crate) fn from_app_config(config: &AppConfig, source_failed_over: bool) -> Self {
        let (source_bootstrap_servers, source_properties) =
            config.source.resolve(source_failed_over);

        Self {
            client_id: config.relay.client_id.clone(),
            max_in_flight_per_partition: config.relay.max_in_flight_per_partition,
            max_in_flight_bytes: config.relay.max_in_flight_bytes as u32,
            source_bootstrap_servers: source_bootstrap_servers.to_string(),
            source_properties: source_properties.clone(),
            failover_consecutive_errors: config.relay.failover_consecutive_errors,
            source_has_backup: config.source.has_backup(),
            destination_has_backup: config.destination.has_backup(),
            retry_backoff: config.retry_backoff(),
            queue_timeout: Timeout::After(Duration::from_millis(config.relay.queue_timeout_ms)),
        }
    }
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

pub(crate) async fn run_partition_relay(
    config: TaskConfig,
    mapping: TopicMapping,
    partition: i32,
    start_offset: Offset,
    offset_store: Arc<OffsetStore>,
    producer: FutureProducer,
    mut shutdown: watch::Receiver<bool>,
    in_flight_bytes: Arc<Semaphore>,
) -> Result<()> {
    let consumer = build_partition_consumer(&config, &mapping, partition, start_offset)?;
    let mapping_id = mapping.mapping_id();
    let relay_target = Arc::new(RelayTarget::new(&mapping));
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
                        &in_flight_bytes,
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
    target: Arc<RelayTarget>,
    partition: i32,
    message: OwnedMessage,
    queue_timeout: Timeout,
    retry_backoff: Duration,
    _byte_budget_permit: OwnedSemaphorePermit,
    mut shutdown: watch::Receiver<bool>,
) -> DeliveryFuture {
    async move {
        let mapping_id = target.mapping_id.as_str();
        let next_offset = message.offset() + 1;
        let owned_headers = message.headers().map(clone_headers);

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
            if let Some(ref headers) = owned_headers {
                record = record.headers(headers.clone());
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

async fn next_delivery_outcome(in_flight: &mut FuturesOrdered<DeliveryFuture>) -> Result<DeliveryOutcome> {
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

async fn acquire_in_flight_bytes(
    budget: &Arc<Semaphore>,
    message_size: u32,
    max_in_flight_bytes: u32,
) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
    let permits = message_size.max(1).min(max_in_flight_bytes);
    Arc::clone(budget).acquire_many_owned(permits).await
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use crate::config::{AppConfig, KafkaEndpoint, RelayConfig};

    use super::TaskConfig;

    #[test]
    fn task_config_from_app_config_uses_resolved_source_and_failover_fields() {
        let mut source_properties = BTreeMap::new();
        source_properties.insert("security.protocol".to_string(), "SASL_SSL".to_string());

        let mut source_backup_properties = BTreeMap::new();
        source_backup_properties.insert("security.protocol".to_string(), "PLAINTEXT".to_string());

        let app_config = AppConfig {
            relay: RelayConfig {
                failover_consecutive_errors: 7,
                ..RelayConfig::default()
            },
            source: KafkaEndpoint {
                bootstrap_servers: "source-primary:9092".to_string(),
                properties: source_properties,
                backup_bootstrap_servers: Some("source-backup:9092".to_string()),
                backup_properties: Some(source_backup_properties.clone()),
            },
            destination: KafkaEndpoint {
                bootstrap_servers: "destination-primary:9092".to_string(),
                properties: BTreeMap::new(),
                backup_bootstrap_servers: Some("destination-backup:9092".to_string()),
                backup_properties: None,
            },
            topics: vec![],
        };

        let task_config = TaskConfig::from_app_config(&app_config, true);

        assert_eq!(task_config.source_bootstrap_servers, "source-backup:9092");
        assert_eq!(task_config.source_properties, source_backup_properties);
        assert_eq!(task_config.failover_consecutive_errors, 7);
        assert!(task_config.source_has_backup);
        assert!(task_config.destination_has_backup);
    }

    #[test]
    fn task_config_from_app_config_uses_primary_source_when_not_failed_over() {
        let mut source_properties = BTreeMap::new();
        source_properties.insert("compression.type".to_string(), "lz4".to_string());

        let app_config = AppConfig {
            relay: RelayConfig {
                offset_file: PathBuf::from("offsets.json"),
                ..RelayConfig::default()
            },
            source: KafkaEndpoint {
                bootstrap_servers: "source-primary:9092".to_string(),
                properties: source_properties.clone(),
                backup_bootstrap_servers: Some("source-backup:9092".to_string()),
                backup_properties: None,
            },
            destination: KafkaEndpoint {
                bootstrap_servers: "destination-primary:9092".to_string(),
                properties: BTreeMap::new(),
                backup_bootstrap_servers: None,
                backup_properties: None,
            },
            topics: vec![],
        };

        let task_config = TaskConfig::from_app_config(&app_config, false);

        assert_eq!(task_config.source_bootstrap_servers, "source-primary:9092");
        assert_eq!(task_config.source_properties, source_properties);
        assert!(!task_config.destination_has_backup);
    }
}
