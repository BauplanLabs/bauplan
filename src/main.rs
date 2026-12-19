mod cli;

use std::{io, process::ExitCode};

use bauplan_api::error::GenericError;
use clap::Parser;
use tracing_subscriber::{EnvFilter, fmt};

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) if is_broken_pipe(err.as_ref()) => ExitCode::SUCCESS,
        Err(err) => {
            anstream::eprintln!("Error: {}", report(&err));
            ExitCode::FAILURE
        }
    }
}

// A broken pipe further down the error chain can be a failed HTTP request.
fn is_broken_pipe(err: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(err) = err.downcast_ref::<io::Error>() {
        return err.kind() == io::ErrorKind::BrokenPipe;
    }

    err.downcast_ref::<serde_json::Error>()
        .and_then(serde_json::Error::io_error_kind)
        == Some(io::ErrorKind::BrokenPipe)
}

/// An error with its causes, like anyhow prints them. We skip the generic
/// variant of the api errors because it only contains a fixed message, so we
/// show the error inside it.
fn report(err: &anyhow::Error) -> String {
    let mut chain = err.chain().filter(|err| {
        !err.source()
            .is_some_and(|source| source.is::<GenericError>())
    });
    let mut report = chain.next().map(ToString::to_string).unwrap_or_default();

    let causes: Vec<_> = chain.collect();
    match causes.as_slice() {
        [] => {}
        [cause] => report.push_str(&format!("\n\nCaused by:\n    {cause}")),
        causes => {
            report.push_str("\n\nCaused by:");
            for (n, cause) in causes.iter().enumerate() {
                report.push_str(&format!("\n    {n}: {cause}"));
            }
        }
    }

    let backtrace = err.backtrace();
    if backtrace.status() == std::backtrace::BacktraceStatus::Captured {
        report.push_str(&format!("\n\nStack backtrace:\n{backtrace}"));
    }
    report
}

fn run() -> anyhow::Result<()> {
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
