use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, StreamExt};
use rdkafka::Offset;
use rdkafka::error::RDKafkaErrorCode;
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
    Acked {
        next_offset: i64,
        bytes: u64,
        latency: Duration,
    },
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
    let mut checkpoint_store = Some(offset_store.as_ref());
    let mut shutting_down = *shutdown.borrow();
    metrics.inc_relay_tasks();
    let _task_guard = TaskGauge(metrics.clone());

    loop {
        if shutting_down {
            while let Some(outcome) = in_flight.next().await {
                persist_delivery_outcome(
                    mapping_id,
                    partition,
                    &mut checkpoint_store,
                    &metrics,
                    outcome?,
                )
                .await;
            }
            info!(mapping = %mapping_id, partition, "drained partition relay in-flight messages");
            return Ok(());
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
                persist_delivery_outcome(mapping_id, partition, &mut checkpoint_store, &metrics, delivery_result?).await;
            }
            message = consumer.recv(), if in_flight.len() < config.max_in_flight_per_partition => {
                let message = match message {
                    Ok(message) => message,
                    Err(err) => {
                        metrics.inc_consume_error(mapping_id, partition);
                        if matches!(
                            err.rdkafka_error_code(),
                            Some(RDKafkaErrorCode::AutoOffsetReset | RDKafkaErrorCode::OffsetOutOfRange)
                        ) {
                            return Err(anyhow!(
                                "source offset out of range for {} partition {partition} (mapping {mapping_id}): {err}",
                                mapping.source_topic
                            ));
                        }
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
                            persist_delivery_outcome(mapping_id, partition, &mut checkpoint_store, &metrics, delivery_result?).await;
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
            if *shutdown.borrow() || shutdown.has_changed().is_err() {
                metrics.inc_produce_cancelled(mapping_id, partition);
                info!(mapping = %mapping_id, source_partition = partition, source_offset = message.offset(), "shutdown interrupted in-flight produce before ack");
                return Ok(DeliveryOutcome::Cancelled);
            }

            let mut record = FutureRecord::<[u8], [u8]>::to(target.destination_topic.as_str())
                .partition(partition);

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

async fn next_delivery_outcome(
    in_flight: &mut FuturesOrdered<DeliveryFuture>,
) -> Result<DeliveryOutcome> {
    match in_flight.next().await {
        Some(result) => result,
        None => Err(anyhow!("relay delivery queue unexpectedly ended")),
    }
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
    checkpoint_store: &mut Option<&OffsetStore>,
    metrics: &Metrics,
    outcome: DeliveryOutcome,
) {
    metrics.dec_in_flight(mapping_id, partition);
    match outcome {
        DeliveryOutcome::Acked {
            next_offset,
            bytes,
            latency,
        } => {
            if let Some(offset_store) = checkpoint_store.as_deref() {
                offset_store.set(mapping_id, partition, next_offset).await;
            }
            metrics.record_message_produced(mapping_id, partition, bytes, latency.as_secs_f64());
        }
        DeliveryOutcome::Cancelled => {
            checkpoint_store.take();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use futures::FutureExt;
    use futures::stream::{FuturesOrdered, StreamExt};
    use prometheus::Registry;
    use tokio::sync::{Semaphore, oneshot};

    use super::{
        DeliveryFuture, DeliveryOutcome, acquire_in_flight_bytes, persist_delivery_outcome,
    };
    use crate::metrics::{Metrics, render};
    use crate::offsets::OffsetStore;

    #[tokio::test]
    async fn pipelined_ack_cancel_ack_stops_checkpoint_and_releases_permits() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("hermes-relay-{}-{unique}", std::process::id()));
        let offset_store = Arc::new(OffsetStore::load(dir.join("offsets.json")).await.unwrap());
        let registry = Arc::new(Registry::new());
        let metrics = Arc::new(Metrics::new(registry.clone()).unwrap());
        let budget = Arc::new(Semaphore::new(100));
        let mut in_flight = FuturesOrdered::<DeliveryFuture>::new();
        let mut checkpoint_store = Some(offset_store.as_ref());

        let third_finished = Arc::new(AtomicBool::new(false));
        let (tx0, rx0) = oneshot::channel::<()>();
        let (tx1, rx1) = oneshot::channel::<()>();

        let p0 = acquire_in_flight_bytes(&budget, 30, 100).await.unwrap();
        let p1 = acquire_in_flight_bytes(&budget, 30, 100).await.unwrap();
        let p2 = acquire_in_flight_bytes(&budget, 30, 100).await.unwrap();
        assert_eq!(budget.available_permits(), 10);

        for _ in 0..3 {
            metrics.inc_in_flight("orders", 0);
        }
        in_flight.push_back(
            async move {
                let _permit = p0;
                rx0.await.unwrap();
                Ok(DeliveryOutcome::Acked {
                    next_offset: 1,
                    bytes: 30,
                    latency: Duration::ZERO,
                })
            }
            .boxed(),
        );
        in_flight.push_back(
            async move {
                let _permit = p1;
                rx1.await.unwrap();
                Ok(DeliveryOutcome::Cancelled)
            }
            .boxed(),
        );
        let third_flag = third_finished.clone();
        in_flight.push_back(
            async move {
                let _permit = p2;
                third_flag.store(true, Ordering::SeqCst);
                Ok(DeliveryOutcome::Acked {
                    next_offset: 3,
                    bytes: 30,
                    latency: Duration::ZERO,
                })
            }
            .boxed(),
        );

        // Polling while earlier deliveries are pending still polls later pipelined deliveries.
        tokio::select! {
            biased;
            _ = in_flight.next() => panic!("first delivery should remain pending"),
            _ = std::future::ready(()) => {}
        }
        assert!(third_finished.load(Ordering::SeqCst));
        assert_eq!(budget.available_permits(), 40);

        tx0.send(()).unwrap();
        tx1.send(()).unwrap();
        while let Some(outcome) = in_flight.next().await {
            persist_delivery_outcome(
                "orders",
                0,
                &mut checkpoint_store,
                &metrics,
                outcome.unwrap(),
            )
            .await;
        }

        assert_eq!(offset_store.get("orders", 0).await, Some(1));
        assert_eq!(budget.available_permits(), 100);
        let rendered = String::from_utf8(render(&registry).unwrap()).unwrap();
        assert!(
            rendered
                .contains("hermes_messages_produced_total{mapping=\"orders\",partition=\"0\"} 2")
        );
        assert!(
            rendered.contains("hermes_in_flight_messages{mapping=\"orders\",partition=\"0\"} 0")
        );

        let _ = std::fs::remove_dir_all(dir);
    }
}
