use std::sync::Arc;

use anyhow::{Context, Result};
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};

/// Pre-registered Prometheus metrics shared across relay tasks.
///
/// All `*_total` counters and offset gauges are labelled by `mapping` and
/// `partition`. Latency histograms are labelled by `mapping` only to keep
/// cardinality manageable.
pub(crate) struct Metrics {
    registry: Arc<Registry>,

    messages_consumed_total: IntCounterVec,
    messages_consumed_bytes_total: IntCounterVec,
    messages_produced_total: IntCounterVec,
    messages_produced_bytes_total: IntCounterVec,
    produce_retries_total: IntCounterVec,
    produce_cancelled_total: IntCounterVec,
    consume_errors_total: IntCounterVec,
    produce_errors_total: IntCounterVec,
    metadata_fetch_errors_total: IntCounterVec,
    offset_flushes_total: IntCounterVec,

    in_flight_messages: IntGaugeVec,
    in_flight_bytes_available: IntGauge,
    last_consumed_offset: IntGaugeVec,
    last_persisted_offset: IntGaugeVec,
    ready: IntGauge,
    partition_relay_tasks_running: IntGauge,

    produce_latency_seconds: HistogramVec,
    byte_budget_wait_seconds: HistogramVec,
    offset_flush_latency_seconds: prometheus::Histogram,
}

const MAPPING_PARTITION_LABELS: &[&str] = &["mapping", "partition"];
const MAPPING_LABELS: &[&str] = &["mapping"];
const CLUSTER_LABELS: &[&str] = &["cluster"];
const OUTCOME_LABELS: &[&str] = &["outcome"];

impl Metrics {
    pub(crate) fn new(registry: Arc<Registry>) -> Result<Self> {
        let messages_consumed_total = register_int_counter_vec(
            &registry,
            "hermes_messages_consumed_total",
            "Messages received from the source cluster",
            MAPPING_PARTITION_LABELS,
        )?;
        let messages_consumed_bytes_total = register_int_counter_vec(
            &registry,
            "hermes_messages_consumed_bytes_total",
            "Bytes received from the source cluster (estimated, includes headers/key/value)",
            MAPPING_PARTITION_LABELS,
        )?;
        let messages_produced_total = register_int_counter_vec(
            &registry,
            "hermes_messages_produced_total",
            "Messages successfully acknowledged by the destination cluster",
            MAPPING_PARTITION_LABELS,
        )?;
        let messages_produced_bytes_total = register_int_counter_vec(
            &registry,
            "hermes_messages_produced_bytes_total",
            "Bytes acknowledged by the destination cluster",
            MAPPING_PARTITION_LABELS,
        )?;
        let produce_retries_total = register_int_counter_vec(
            &registry,
            "hermes_produce_retries_total",
            "Number of produce retry attempts after a failed send",
            MAPPING_PARTITION_LABELS,
        )?;
        let produce_cancelled_total = register_int_counter_vec(
            &registry,
            "hermes_produce_cancelled_total",
            "In-flight produces cancelled by shutdown before ack",
            MAPPING_PARTITION_LABELS,
        )?;
        let consume_errors_total = register_int_counter_vec(
            &registry,
            "hermes_consume_errors_total",
            "Errors returned by the source consumer's recv()",
            MAPPING_PARTITION_LABELS,
        )?;
        let produce_errors_total = register_int_counter_vec(
            &registry,
            "hermes_produce_errors_total",
            "Errors returned by the destination producer's send()",
            MAPPING_PARTITION_LABELS,
        )?;
        let metadata_fetch_errors_total = register_int_counter_vec(
            &registry,
            "hermes_metadata_fetch_errors_total",
            "Errors fetching topic metadata, labelled by cluster",
            CLUSTER_LABELS,
        )?;
        let offset_flushes_total = register_int_counter_vec(
            &registry,
            "hermes_offset_flushes_total",
            "Offset file flush attempts, labelled by outcome (ok|err)",
            OUTCOME_LABELS,
        )?;

        let in_flight_messages = register_int_gauge_vec(
            &registry,
            "hermes_in_flight_messages",
            "Messages currently awaiting destination acknowledgement",
            MAPPING_PARTITION_LABELS,
        )?;
        let in_flight_bytes_available = register_int_gauge(
            &registry,
            "hermes_in_flight_bytes_available",
            "Available permits in the global in-flight byte semaphore",
        )?;
        let last_consumed_offset = register_int_gauge_vec(
            &registry,
            "hermes_last_consumed_offset",
            "Most recently consumed source offset",
            MAPPING_PARTITION_LABELS,
        )?;
        let last_persisted_offset = register_int_gauge_vec(
            &registry,
            "hermes_last_persisted_offset",
            "Most recently persisted next-offset (one past last acked source offset)",
            MAPPING_PARTITION_LABELS,
        )?;
        let ready = register_int_gauge(
            &registry,
            "hermes_ready",
            "1 if hermes has finished startup and is relaying; 0 otherwise",
        )?;
        let partition_relay_tasks_running = register_int_gauge(
            &registry,
            "hermes_partition_relay_tasks_running",
            "Number of partition relay tasks currently running",
        )?;

        let produce_latency_seconds = register_histogram_vec(
            &registry,
            "hermes_produce_latency_seconds",
            "Time from FutureRecord send to delivery acknowledgement",
            MAPPING_LABELS,
            prometheus::DEFAULT_BUCKETS.to_vec(),
        )?;
        let byte_budget_wait_seconds = register_histogram_vec(
            &registry,
            "hermes_byte_budget_wait_seconds",
            "Time spent waiting for the global in-flight byte semaphore",
            MAPPING_LABELS,
            // Mostly near-zero with occasional spikes; coarse buckets are fine.
            vec![0.0001, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0],
        )?;
        let offset_flush_latency_seconds = {
            let opts = HistogramOpts::new(
                "hermes_offset_flush_latency_seconds",
                "Wall-clock latency of OffsetStore::flush() invocations",
            );
            let histogram = prometheus::Histogram::with_opts(opts)
                .context("failed to build hermes_offset_flush_latency_seconds")?;
            registry
                .register(Box::new(histogram.clone()))
                .context("failed to register hermes_offset_flush_latency_seconds")?;
            histogram
        };

        Ok(Self {
            registry,
            messages_consumed_total,
            messages_consumed_bytes_total,
            messages_produced_total,
            messages_produced_bytes_total,
            produce_retries_total,
            produce_cancelled_total,
            consume_errors_total,
            produce_errors_total,
            metadata_fetch_errors_total,
            offset_flushes_total,
            in_flight_messages,
            in_flight_bytes_available,
            last_consumed_offset,
            last_persisted_offset,
            ready,
            partition_relay_tasks_running,
            produce_latency_seconds,
            byte_budget_wait_seconds,
            offset_flush_latency_seconds,
        })
    }

    pub(crate) fn registry(&self) -> &Registry {
        &self.registry
    }

    fn partition_label(partition: i32) -> String {
        partition.to_string()
    }

    pub(crate) fn record_message_consumed(&self, mapping: &str, partition: i32, bytes: u64, offset: i64) {
        let part = Self::partition_label(partition);
        self.messages_consumed_total
            .with_label_values(&[mapping, &part])
            .inc();
        self.messages_consumed_bytes_total
            .with_label_values(&[mapping, &part])
            .inc_by(bytes);
        self.last_consumed_offset
            .with_label_values(&[mapping, &part])
            .set(offset);
    }

    pub(crate) fn record_message_produced(
        &self,
        mapping: &str,
        partition: i32,
        bytes: u64,
        latency_seconds: f64,
    ) {
        let part = Self::partition_label(partition);
        self.messages_produced_total
            .with_label_values(&[mapping, &part])
            .inc();
        self.messages_produced_bytes_total
            .with_label_values(&[mapping, &part])
            .inc_by(bytes);
        self.produce_latency_seconds
            .with_label_values(&[mapping])
            .observe(latency_seconds);
    }

    pub(crate) fn inc_produce_retry(&self, mapping: &str, partition: i32) {
        let part = Self::partition_label(partition);
        self.produce_retries_total
            .with_label_values(&[mapping, &part])
            .inc();
    }

    pub(crate) fn inc_produce_error(&self, mapping: &str, partition: i32) {
        let part = Self::partition_label(partition);
        self.produce_errors_total
            .with_label_values(&[mapping, &part])
            .inc();
    }

    pub(crate) fn inc_produce_cancelled(&self, mapping: &str, partition: i32) {
        let part = Self::partition_label(partition);
        self.produce_cancelled_total
            .with_label_values(&[mapping, &part])
            .inc();
    }

    pub(crate) fn inc_consume_error(&self, mapping: &str, partition: i32) {
        let part = Self::partition_label(partition);
        self.consume_errors_total
            .with_label_values(&[mapping, &part])
            .inc();
    }

    pub(crate) fn inc_metadata_fetch_error(&self, cluster: &str) {
        self.metadata_fetch_errors_total
            .with_label_values(&[cluster])
            .inc();
    }

    pub(crate) fn observe_byte_budget_wait(&self, mapping: &str, seconds: f64) {
        self.byte_budget_wait_seconds
            .with_label_values(&[mapping])
            .observe(seconds);
    }

    pub(crate) fn inc_in_flight(&self, mapping: &str, partition: i32) {
        let part = Self::partition_label(partition);
        self.in_flight_messages
            .with_label_values(&[mapping, &part])
            .inc();
    }

    pub(crate) fn dec_in_flight(&self, mapping: &str, partition: i32) {
        let part = Self::partition_label(partition);
        self.in_flight_messages
            .with_label_values(&[mapping, &part])
            .dec();
    }

    pub(crate) fn set_last_persisted_offset(&self, mapping: &str, partition: i32, offset: i64) {
        let part = Self::partition_label(partition);
        self.last_persisted_offset
            .with_label_values(&[mapping, &part])
            .set(offset);
    }

    pub(crate) fn set_in_flight_bytes_available(&self, available: i64) {
        self.in_flight_bytes_available.set(available);
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.set(if ready { 1 } else { 0 });
    }

    pub(crate) fn inc_relay_tasks(&self) {
        self.partition_relay_tasks_running.inc();
    }

    pub(crate) fn dec_relay_tasks(&self) {
        self.partition_relay_tasks_running.dec();
    }

    pub(crate) fn record_offset_flush(&self, latency_seconds: f64, success: bool) {
        self.offset_flush_latency_seconds.observe(latency_seconds);
        let outcome = if success { "ok" } else { "err" };
        self.offset_flushes_total
            .with_label_values(&[outcome])
            .inc();
    }
}

pub(crate) fn render(registry: &Registry) -> Result<Vec<u8>> {
    let metric_families = registry.gather();
    let mut buffer = Vec::with_capacity(4096);
    let encoder = TextEncoder::new();
    encoder
        .encode(&metric_families, &mut buffer)
        .context("failed to encode metrics")?;
    Ok(buffer)
}

fn register_int_counter_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntCounterVec> {
    let counter = IntCounterVec::new(Opts::new(name, help), labels)
        .with_context(|| format!("failed to build {name}"))?;
    registry
        .register(Box::new(counter.clone()))
        .with_context(|| format!("failed to register {name}"))?;
    Ok(counter)
}

fn register_int_gauge_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntGaugeVec> {
    let gauge = IntGaugeVec::new(Opts::new(name, help), labels)
        .with_context(|| format!("failed to build {name}"))?;
    registry
        .register(Box::new(gauge.clone()))
        .with_context(|| format!("failed to register {name}"))?;
    Ok(gauge)
}

fn register_int_gauge(registry: &Registry, name: &str, help: &str) -> Result<IntGauge> {
    let gauge = IntGauge::new(name, help).with_context(|| format!("failed to build {name}"))?;
    registry
        .register(Box::new(gauge.clone()))
        .with_context(|| format!("failed to register {name}"))?;
    Ok(gauge)
}

fn register_histogram_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
    buckets: Vec<f64>,
) -> Result<HistogramVec> {
    let opts = HistogramOpts::new(name, help).buckets(buckets);
    let histogram = HistogramVec::new(opts, labels)
        .with_context(|| format!("failed to build {name}"))?;
    registry
        .register(Box::new(histogram.clone()))
        .with_context(|| format!("failed to register {name}"))?;
    Ok(histogram)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_register_and_render_without_panics() {
        let registry = Arc::new(Registry::new());
        let metrics = Metrics::new(registry.clone()).expect("metrics build");

        metrics.record_message_consumed("orders", 0, 1234, 42);
        metrics.record_message_produced("orders", 0, 1234, 0.005);
        metrics.inc_produce_retry("orders", 0);
        metrics.inc_in_flight("orders", 0);
        metrics.dec_in_flight("orders", 0);
        metrics.set_in_flight_bytes_available(1_000_000);
        metrics.set_ready(true);
        metrics.inc_relay_tasks();
        metrics.record_offset_flush(0.001, true);
        metrics.set_last_persisted_offset("orders", 0, 43);

        let rendered = render(&registry).expect("encode");
        let text = String::from_utf8(rendered).expect("utf8");

        for name in [
            "hermes_messages_consumed_total",
            "hermes_messages_produced_total",
            "hermes_produce_retries_total",
            "hermes_in_flight_bytes_available",
            "hermes_ready",
            "hermes_partition_relay_tasks_running",
            "hermes_offset_flushes_total",
            "hermes_offset_flush_latency_seconds",
            "hermes_produce_latency_seconds",
            "hermes_last_persisted_offset",
        ] {
            assert!(text.contains(name), "expected {name} in output, got:\n{text}");
        }
    }
}
