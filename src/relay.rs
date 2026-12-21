use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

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
use crate::metrics::Metrics;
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
    pub(crate) retry_backoff: Duration,
    pub(crate) queue_timeout: Timeout,
}

impl TaskConfig {
    pub(crate) fn from_app_config(config: &AppConfig) -> Self {
        Self {
            client_id: config.relay.client_id.clone(),
            max_in_flight_per_partition: config.relay.max_in_flight_per_partition,
            max_in_flight_bytes: config.relay.max_in_flight_bytes as u32,
            source_bootstrap_servers: config.source.bootstrap_servers.clone(),
            source_properties: config.source.properties.clone(),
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
    Acked { next_offset: i64, bytes: u64, latency: Duration },
    Cancelled,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_partition_relay(
    config: TaskConfig,
    mapping: TopicMapping,
    partition: i32,
    start_offset: Offset,
    offset_store: Arc<OffsetStore>,
    producer: FutureProducer,
    mut shutdown: watch::Receiver<bool>,
    in_flight_bytes: Arc<Semaphore>,
    metrics: Arc<Metrics>,
) -> Result<()> {
    let consumer = build_partition_consumer(&config, &mapping, partition, start_offset)?;
    let mapping_id = mapping.mapping_id();
    let relay_target = Arc::new(RelayTarget::new(&mapping));
    let mut in_flight = FuturesOrdered::<DeliveryFuture>::new();
    let mut shutting_down = false;
    metrics.inc_relay_tasks();
    let _task_guard = TaskGauge(metrics.clone());

    loop {
        while in_flight.len() >= config.max_in_flight_per_partition {
            drain_next_delivery(mapping_id, partition, &offset_store, &metrics, &mut in_flight)
                .await?;
        }

        if shutting_down {
            match in_flight.next().await {
                Some(outcome) => {
                    persist_delivery_outcome(
                        mapping_id,
                        partition,
                        &offset_store,
                        &metrics,
                        outcome?,
                    )
                    .await;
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
                persist_delivery_outcome(mapping_id, partition, &offset_store, &metrics, delivery_result?).await;
            }
            message = consumer.recv() => {
                let message = match message {
                    Ok(message) => message,
                    Err(err) => {
                        metrics.inc_consume_error(mapping_id, partition);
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

                let message_bytes = estimate_message_size(&message);
                metrics.record_message_consumed(
                    mapping_id,
                    partition,
                    message_bytes as u64,
                    message.offset(),
                );

                let wait_start = Instant::now();
                let acquire_permit = acquire_in_flight_bytes(
                    &in_flight_bytes,
                    message_bytes,
                    config.max_in_flight_bytes,
                );
                tokio::pin!(acquire_permit);

                let permit = loop {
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
                            persist_delivery_outcome(mapping_id, partition, &offset_store, &metrics, delivery_result?).await;
                        }
                        permit_result = &mut acquire_permit => {
                            match permit_result {
                                Ok(permit) => break Some(permit),
                                Err(_) => return Err(anyhow!("in-flight byte budget semaphore closed")),
                            }
                        }
                    }
                };
                metrics.observe_byte_budget_wait(mapping_id, wait_start.elapsed().as_secs_f64());

                if shutting_down {
                    continue;
                }

                let owned_message = message.detach();
                metrics.inc_in_flight(mapping_id, partition);
                in_flight.push_back(relay_message(
                    producer.clone(),
                    relay_target.clone(),
                    partition,
                    owned_message,
                    message_bytes as u64,
                    config.queue_timeout,
                    config.retry_backoff,
                    permit.expect("permit must exist when not shutting down"),
                    shutdown.clone(),
                    metrics.clone(),
                ));
            }
        }
    }
}

/// RAII guard that decrements the running-tasks gauge regardless of how the
/// partition relay loop exits (return, ?, panic).
struct TaskGauge(Arc<Metrics>);

impl Drop for TaskGauge {
    fn drop(&mut self) {
        self.0.dec_relay_tasks();
    }
}

#[allow(clippy::too_many_arguments)]
fn relay_message(
    producer: FutureProducer,
    target: Arc<RelayTarget>,
    partition: i32,
    message: OwnedMessage,
    message_bytes: u64,
    queue_timeout: Timeout,
    retry_backoff: Duration,
    byte_budget_permit: OwnedSemaphorePermit,
    mut shutdown: watch::Receiver<bool>,
    metrics: Arc<Metrics>,
) -> DeliveryFuture {
    async move {
        let _permit = byte_budget_permit;
        let mapping_id = target.mapping_id.as_str();
        let next_offset = message.offset() + 1;
        let owned_headers = message.headers().map(clone_headers);
        let started_at = Instant::now();

        loop {
            if *shutdown.borrow() {
                metrics.inc_produce_cancelled(mapping_id, partition);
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
                    let latency = started_at.elapsed();
                    info!(
                        mapping = %mapping_id,
                        source_partition = partition,
                        source_offset = message.offset(),
                        destination_partition = delivery.partition,
                        destination_offset = delivery.offset,
                        "relayed message"
                    );
                    return Ok(DeliveryOutcome::Acked {
                        next_offset,
                        bytes: message_bytes,
                        latency,
                    });
                }
                Some(Err((err, _owned_message))) => {
                    metrics.inc_produce_error(mapping_id, partition);
                    metrics.inc_produce_retry(mapping_id, partition);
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
                                metrics.inc_produce_cancelled(mapping_id, partition);
                                info!(mapping = %mapping_id, source_partition = partition, source_offset = message.offset(), "shutdown interrupted in-flight produce retry");
                                return Ok(DeliveryOutcome::Cancelled);
                            }
                        }
                    }
                }
                None => {
                    metrics.inc_produce_cancelled(mapping_id, partition);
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
    metrics: &Metrics,
    in_flight: &mut FuturesOrdered<DeliveryFuture>,
) -> Result<()> {
    persist_delivery_outcome(
        mapping_id,
        partition,
        offset_store,
        metrics,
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
    metrics: &Metrics,
    outcome: DeliveryOutcome,
) {
    metrics.dec_in_flight(mapping_id, partition);
    if let DeliveryOutcome::Acked {
        next_offset,
        bytes,
        latency,
    } = outcome
    {
        offset_store.set(mapping_id, partition, next_offset).await;
        metrics.record_message_produced(mapping_id, partition, bytes, latency.as_secs_f64());
    }
}
