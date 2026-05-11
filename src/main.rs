mod admin;
mod app;
mod cli;
mod config;
mod kafka;
mod metrics;
mod offsets;
mod relay;
mod shutdown;
mod telemetry;

use anyhow::Result;
use gumdrop::Options;

use crate::cli::CliOptions;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = CliOptions::parse_args_default_or_exit();
    telemetry::init_tracing();
    app::run(&cli.config_path()).await
}
