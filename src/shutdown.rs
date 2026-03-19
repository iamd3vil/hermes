use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::error;

use crate::offsets::OffsetStore;

pub(crate) fn spawn_offset_flush_task(
    offset_store: Arc<OffsetStore>,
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

pub(crate) async fn flush_offsets_on_exit(offset_store: &OffsetStore) {
    if let Err(err) = offset_store.flush().await {
        error!(error = %err, "failed to flush offsets during shutdown");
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
