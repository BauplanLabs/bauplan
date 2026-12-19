mod cli;

use clap::Parser;
use tracing_subscriber::{EnvFilter, fmt};

fn main() -> anyhow::Result<()> {
    let args = cli::Args::parse();

    // Used by integration tests to validate argument parsing without executing.
    if cfg!(feature = "_check-parse") {
        return Ok(());
    }

    init_logging(args.global.verbose)?;
    cli::run(args)
}

fn init_logging(verbose: bool) -> anyhow::Result<()> {
    let level = if verbose { "debug" } else { "info" };
    let filter = EnvFilter::builder()
        .with_default_directive(format!("bauplan={level}").parse()?)
        .from_env()?;

    let timer = fmt::time::ChronoUtc::new("%Y-%m-%dT%H:%M:%SZ".to_owned());
    let format = fmt::format()
        .with_target(false)
        .with_level(true)
        .with_timer(timer);

    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .event_format(format)
        .with_env_filter(filter)
        .init();

    Ok(())
}
