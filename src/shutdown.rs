use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tracing::error;

use crate::metrics::Metrics;
use crate::offsets::OffsetStore;

pub(crate) fn spawn_offset_flush_task(
    offset_store: Arc<OffsetStore>,
    flush_interval: Duration,
    mut shutdown: watch::Receiver<bool>,
    metrics: Arc<Metrics>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(flush_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    timed_flush(&offset_store, &metrics).await;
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

pub(crate) async fn flush_offsets_on_exit(offset_store: &OffsetStore, metrics: &Metrics) {
    timed_flush(offset_store, metrics).await;
}

async fn timed_flush(offset_store: &OffsetStore, metrics: &Metrics) {
    let started = Instant::now();
    let result = offset_store.flush().await;
    let latency = started.elapsed().as_secs_f64();

    match result {
        Ok(persisted) => {
            metrics.record_offset_flush(latency, true);
            // Surface persisted offsets as gauges so dashboards/alerts can
            // track replication progress without scraping the JSON file.
            // We update from the snapshot `flush()` actually wrote, not a
            // post-flush live read, so a concurrent `set()` between the
            // write and the gauge update cannot make this metric run ahead
            // of what is durable on disk.
            if let Some(persisted) = persisted {
                for (mapping_id, partition, next_offset) in persisted {
                    metrics.set_last_persisted_offset(&mapping_id, partition, next_offset);
                }
            }
        }
        Err(err) => {
            metrics.record_offset_flush(latency, false);
            error!(error = %err, "failed to flush offsets");
        }
    }
}

pub(crate) fn shutdown_requested(
    shutdown_result: std::result::Result<(), watch::error::RecvError>,
    shutdown: &watch::Receiver<bool>,
) -> bool {
    match shutdown_result {
        Ok(()) => *shutdown.borrow(),
        Err(_) => true,
    }
}
