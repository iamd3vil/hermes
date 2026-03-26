use std::sync::Arc;

use anyhow::{Result, anyhow, ensure};
use rdkafka::Offset;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::config::AppConfig;
use crate::failover::FailoverTarget;
use crate::kafka::{build_metadata_consumer, build_producer, fetch_partition_count};
use crate::offsets::OffsetStore;
use crate::relay::{TaskConfig, run_partition_relay};
use crate::shutdown::{flush_offsets_on_exit, spawn_offset_flush_task};

enum RelayOutcome {
    Shutdown,
    Failover(FailoverTarget),
}

pub(crate) async fn run(config_path: &str) -> Result<()> {
    let config = AppConfig::load(config_path).await?;

    info!(config = %config_path, "loaded relay configuration");

    let offset_store = Arc::new(OffsetStore::load(&config.relay.offset_file).await?);
    let mut source_failed_over = false;
    let mut destination_failed_over = false;

    loop {
        let relay_result = run_relay(
            &config,
            offset_store.clone(),
            source_failed_over,
            destination_failed_over,
        )
        .await;

        // Flush offsets after relay cycle drained and before rebuilding clients.
        flush_offsets_on_exit(&offset_store).await;

        match relay_result {
            Ok(RelayOutcome::Shutdown) => {
                info!("shutting down relay");
                return Ok(());
            }
            Ok(RelayOutcome::Failover(target)) => match target {
                FailoverTarget::Source if config.source.has_backup() && !source_failed_over => {
                    let backup_servers = config
                        .source
                        .backup_bootstrap_servers
                        .as_deref()
                        .ok_or_else(|| anyhow!("source failover requested but backup is missing"))?;
                    warn!(target = ?target, backup_servers = %backup_servers, "failing over to backup");
                    source_failed_over = true;
                    continue;
                }
                FailoverTarget::Destination
                    if config.destination.has_backup() && !destination_failed_over =>
                {
                    let backup_servers = config
                        .destination
                        .backup_bootstrap_servers
                        .as_deref()
                        .ok_or_else(|| {
                            anyhow!("destination failover requested but backup is missing")
                        })?;
                    warn!(target = ?target, backup_servers = %backup_servers, "failing over to backup");
                    destination_failed_over = true;
                    continue;
                }
                FailoverTarget::Source => {
                    return Err(anyhow!(
                        "source failover requested but no backup available or source already failed over"
                    ));
                }
                FailoverTarget::Destination => {
                    return Err(anyhow!(
                        "destination failover requested but no backup available or destination already failed over"
                    ));
                }
            },
            Err(err) => {
                info!("shutting down relay");
                return Err(err);
            }
        }
    }
}

async fn run_relay(
    config: &AppConfig,
    offset_store: Arc<OffsetStore>,
    source_failed_over: bool,
    destination_failed_over: bool,
) -> Result<RelayOutcome> {
    let source_metadata_consumer = match build_metadata_consumer(
        &config.source,
        &format!("{}-source-metadata", config.relay.client_id),
        source_failed_over,
    ) {
        Ok(consumer) => consumer,
        Err(err) if config.source.has_backup() && !source_failed_over => {
            warn!(error = %err, "source metadata consumer creation failed; triggering failover");
            return Ok(RelayOutcome::Failover(FailoverTarget::Source));
        }
        Err(err) => return Err(err),
    };

    let destination_metadata_consumer = match build_metadata_consumer(
        &config.destination,
        &format!("{}-destination-metadata", config.relay.client_id),
        destination_failed_over,
    ) {
        Ok(consumer) => consumer,
        Err(err) if config.destination.has_backup() && !destination_failed_over => {
            warn!(error = %err, "destination metadata consumer creation failed; triggering failover");
            return Ok(RelayOutcome::Failover(FailoverTarget::Destination));
        }
        Err(err) => return Err(err),
    };

    let producer = match build_producer(config, destination_failed_over) {
        Ok(producer) => producer,
        Err(err) if config.destination.has_backup() && !destination_failed_over => {
            warn!(error = %err, "destination producer creation failed; triggering failover");
            return Ok(RelayOutcome::Failover(FailoverTarget::Destination));
        }
        Err(err) => return Err(err),
    };
    // Bounded(1) channel: only the first failover signal per cycle is delivered.
    // If source and destination fail simultaneously, one target per restart cycle.
    // The other must re-accumulate errors after the restart.
    let (failover_tx, mut failover_rx) = tokio::sync::mpsc::channel::<FailoverTarget>(1);

    let mut validated_mappings = Vec::with_capacity(config.topics.len());

    for mapping in &config.topics {
        let source_partition_count = match fetch_partition_count(
            &source_metadata_consumer,
            &mapping.source_topic,
            config.metadata_timeout(),
        ) {
            Ok(partition_count) => partition_count,
            Err(err) if config.source.has_backup() && !source_failed_over => {
                warn!(error = %err, topic = %mapping.source_topic, "source partition fetch failed; triggering failover");
                return Ok(RelayOutcome::Failover(FailoverTarget::Source));
            }
            Err(err) => return Err(err),
        };

        let destination_partition_count = match fetch_partition_count(
            &destination_metadata_consumer,
            &mapping.destination_topic,
            config.metadata_timeout(),
        ) {
            Ok(partition_count) => partition_count,
            Err(err) if config.destination.has_backup() && !destination_failed_over => {
                warn!(error = %err, topic = %mapping.destination_topic, "destination partition fetch failed; triggering failover");
                return Ok(RelayOutcome::Failover(FailoverTarget::Destination));
            }
            Err(err) => return Err(err),
        };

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

        validated_mappings.push((mapping.clone(), source_partition_count));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let offset_flush_task = spawn_offset_flush_task(
        offset_store.clone(),
        config.offset_flush_interval(),
        shutdown_rx.clone(),
    );
    let in_flight_bytes = Arc::new(Semaphore::new(config.relay.max_in_flight_bytes));

    let mut join_set = JoinSet::new();

    for (mapping, source_partition_count) in &validated_mappings {
        let task_config = TaskConfig::from_app_config(config, source_failed_over, destination_failed_over);

        for partition in 0..*source_partition_count {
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

            let task_config = task_config.clone();
            let task_mapping = mapping.clone();
            let task_offsets = offset_store.clone();
            let task_producer = producer.clone();
            let task_shutdown = shutdown_rx.clone();
            let task_in_flight_bytes = in_flight_bytes.clone();
            let task_failover_tx = failover_tx.clone();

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
                    task_failover_tx,
                )
                .await
            });
        }
    }

    let shutdown_result = tokio::select! {
        biased;

        _ = tokio::signal::ctrl_c() => {
            info!("received shutdown signal");
            Ok(RelayOutcome::Shutdown)
        }
        failover_target = failover_rx.recv() => {
            match failover_target {
                Some(target) => {
                    info!(target = ?target, "failover signal received; shutting down relay for restart");
                    Ok(RelayOutcome::Failover(target))
                }
                None => {
                    Err(anyhow!("failover channel closed unexpectedly"))
                }
            }
        }
        task_result = join_set.join_next() => {
            // A task exited — but it might have sent a failover signal before returning.
            // Check the failover channel before treating this as a fatal error.
            if let Ok(target) = failover_rx.try_recv() {
                info!(target = ?target, "failover signal received via task exit; shutting down relay for restart");
                Ok(RelayOutcome::Failover(target))
            } else {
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
        }
    };

    let _ = shutdown_tx.send(true);
    let drain_result = drain_join_set(&mut join_set).await;

    if let Err(err) = offset_flush_task.await {
        error!(error = %err, "offset flush task failed during shutdown");
    }

    match shutdown_result {
        Ok(outcome @ RelayOutcome::Failover(_)) => {
            // The task that triggered failover returns Err, which drain_join_set
            // collects. Log unexpected drain errors but don't fail the restart.
            if let Err(err) = drain_result {
                warn!(error = %err, "relay task error during failover drain (expected from triggering task)");
            }
            Ok(outcome)
        }
        Ok(outcome) => {
            drain_result?;
            Ok(outcome)
        }
        Err(err) => Err(err),
    }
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
