use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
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

pub(crate) async fn flush_offsets(offset_store: &OffsetStore, metrics: &Metrics) -> Result<()> {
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
            Ok(())
        }
        Err(err) => {
            metrics.record_offset_flush(latency, false);
            Err(err)
        }
    }
}

pub(crate) async fn flush_offsets_on_exit(offset_store: &OffsetStore, metrics: &Metrics) {
    timed_flush(offset_store, metrics).await;
}

async fn timed_flush(offset_store: &OffsetStore, metrics: &Metrics) {
    if let Err(err) = flush_offsets(offset_store, metrics).await {
        error!(error = %err, "failed to flush offsets");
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use prometheus::Registry;

    use super::flush_offsets;
    use crate::metrics::{self, Metrics};
    use crate::offsets::OffsetStore;

    #[tokio::test]
    async fn flush_offsets_persists_snapshot_and_updates_metrics() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("hermes-flush-{}-{unique}", std::process::id()));
        let path = dir.join("offsets.json");

        let store = OffsetStore::load(&path).await.unwrap();
        let registry = Arc::new(Registry::new());
        let metrics = Metrics::new(registry.clone()).unwrap();

        store.set("orders", 0, 42).await;
        flush_offsets(&store, &metrics).await.unwrap();

        let reloaded = OffsetStore::load(&path).await.unwrap();
        assert_eq!(reloaded.get("orders", 0).await, Some(42));

        let rendered = String::from_utf8(metrics::render(&registry).unwrap()).unwrap();
        assert!(rendered.contains("hermes_offset_flushes_total{outcome=\"ok\"} 1"));
        assert!(
            rendered
                .contains("hermes_last_persisted_offset{mapping=\"orders\",partition=\"0\"} 42")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
