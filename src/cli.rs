use gumdrop::Options;

const DEFAULT_CONFIG_PATH: &str = "hermes.toml";

#[derive(Debug, Options)]
pub(crate) struct CliOptions {
    #[options(help = "show help information")]
    help: bool,

    #[options(help = "path to TOML config file")]
    config: Option<String>,
}

impl CliOptions {
    pub(crate) fn config_path(&self) -> &str {
        self.config.as_deref().unwrap_or(DEFAULT_CONFIG_PATH)
    }
}
