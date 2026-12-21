use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result, anyhow, ensure};
use prometheus::Registry;
use rdkafka::Offset;
use rdkafka::consumer::Consumer;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::admin;
use crate::config::AppConfig;
use crate::kafka::{build_metadata_consumer, build_producer, fetch_partition_count};
use crate::metrics::Metrics;
use crate::offsets::OffsetStore;
use crate::relay::{TaskConfig, run_partition_relay};
use crate::shutdown::{flush_offsets, flush_offsets_on_exit, spawn_offset_flush_task};

pub(crate) async fn run(config_path: &str) -> Result<()> {
    let config = AppConfig::load(config_path).await?;

    info!(config = %config_path, "loaded relay configuration");

    let registry = Arc::new(Registry::new());
    let metrics = Arc::new(Metrics::new(registry.clone())?);
    let ready = Arc::new(AtomicBool::new(false));

    let offset_store = Arc::new(OffsetStore::load(&config.relay.offset_file).await?);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let in_flight_bytes = Arc::new(Semaphore::new(config.relay.max_in_flight_bytes));

    // Bind the admin listener synchronously so a port conflict (or other
    // bind error) fails startup *before* relay tasks spawn and `ready` is
    // set; otherwise scrapers/probes would silently miss the endpoints.
    let admin_task = match config.relay.metrics_socket_addr()? {
        Some(addr) => {
            let listener = admin::bind(addr).await?;
            let metrics = metrics.clone();
            let in_flight_bytes = in_flight_bytes.clone();
            let ready = ready.clone();
            let shutdown = shutdown_rx.clone();
            Some(tokio::spawn(async move {
                if let Err(err) =
                    admin::serve(listener, metrics, in_flight_bytes, ready, shutdown).await
                {
                    error!(error = %err, "admin HTTP server exited with error");
                }
            }))
        }
        None => {
            info!("metrics disabled; admin HTTP server not started");
            None
        }
    };

    let source_metadata_consumer = build_metadata_consumer(
        &config.source,
        &format!("{}-source-metadata", config.relay.client_id),
    )?;
    let destination_metadata_consumer = build_metadata_consumer(
        &config.destination,
        &format!("{}-destination-metadata", config.relay.client_id),
    )?;
    let producer = build_producer(&config)?;

    let mut assignments = Vec::new();

    for mapping in &config.topics {
        let source_partition_count = fetch_partition_count(
            &source_metadata_consumer,
            &mapping.source_topic,
            config.metadata_timeout(),
        )
        .inspect_err(|_| metrics.inc_metadata_fetch_error("source"))?;
        let destination_partition_count = fetch_partition_count(
            &destination_metadata_consumer,
            &mapping.destination_topic,
            config.metadata_timeout(),
        )
        .inspect_err(|_| metrics.inc_metadata_fetch_error("destination"))?;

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
            let start_offset = match stored_offset {
                Some(offset) => Offset::Offset(offset),
                None => match mapping.initial_offset.to_rdkafka_offset() {
                    Offset::End => {
                        let (_, high) = source_metadata_consumer
                            .fetch_watermarks(
                                &mapping.source_topic,
                                partition,
                                config.metadata_timeout(),
                            )
                            .inspect_err(|_| metrics.inc_metadata_fetch_error("source"))
                            .with_context(|| {
                                format!(
                                    "failed to fetch watermarks for {} partition {}",
                                    mapping.source_topic, partition
                                )
                            })?;
                        ensure!(
                            high >= 0,
                            "invalid high watermark {high} for {} partition {}",
                            mapping.source_topic,
                            partition
                        );
                        offset_store
                            .set(mapping.mapping_id(), partition, high)
                            .await;
                        Offset::Offset(high)
                    }
                    offset => offset,
                },
            };

            assignments.push((mapping.clone(), partition, start_offset));
        }
    }

    flush_offsets(&offset_store, &metrics)
        .await
        .context("failed to persist initial offsets before starting relays")?;

    let offset_flush_task = spawn_offset_flush_task(
        offset_store.clone(),
        config.offset_flush_interval(),
        shutdown_rx.clone(),
        metrics.clone(),
    );

    let task_config = TaskConfig::from_app_config(&config);
    let mut join_set = JoinSet::new();

    for (mapping, partition, start_offset) in assignments {
        info!(
            mapping = %mapping.mapping_id(),
            partition,
            start_offset = ?start_offset,
            "starting partition relay"
        );

        let task_config = task_config.clone();
        let task_offsets = offset_store.clone();
        let task_producer = producer.clone();
        let task_shutdown = shutdown_rx.clone();
        let task_in_flight_bytes = in_flight_bytes.clone();
        let task_metrics = metrics.clone();

        join_set.spawn(async move {
            run_partition_relay(
                task_config,
                mapping,
                partition,
                start_offset,
                task_offsets,
                task_producer,
                task_shutdown,
                task_in_flight_bytes,
                task_metrics,
            )
            .await
        });
    }

    ready.store(true, Ordering::Release);
    metrics.set_ready(true);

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

    ready.store(false, Ordering::Release);
    metrics.set_ready(false);
    let _ = shutdown_tx.send(true);
    let drain_result = drain_join_set(&mut join_set).await;

    if let Err(err) = offset_flush_task.await {
        error!(error = %err, "offset flush task failed during shutdown");
    }

    if let Some(admin_task) = admin_task
        && let Err(err) = admin_task.await
    {
        warn!(error = %err, "admin HTTP server task failed to join cleanly");
    }

    flush_offsets_on_exit(&offset_store, &metrics).await;

    info!("shutting down relay");

    shutdown_result?;
    drain_result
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
