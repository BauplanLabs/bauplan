use std::io::{Write, stdout};

use bauplan_api::diagnostic::{Diagnostic, Severity};
use bauplan_api::job::{JobDetails, JobFailure, JobFilters, JobStatus, TaskFailure, TaskStatus};
use tabwriter::TabWriter;

use crate::cli::{
    Cli, Output, api_error,
    color::{CliExamples, GREEN, format_datetime},
    paginate::paginate,
};

#[derive(Debug, clap::Args)]
pub(crate) struct JobArgs {
    #[command(subcommand)]
    pub command: JobCommand,
}

#[derive(Debug, clap::Subcommand)]
pub(crate) enum JobCommand {
    /// List your jobs, newest first
    #[clap(alias = "list")]
    Ls(JobLsArgs),
    /// Get information about a job
    Get(JobGetArgs),
    /// Stop a job
    Stop(JobStopArgs),
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # List your recent jobs
  bauplan job ls

  # List recent jobs from all users
  bauplan job ls --all

  # Request the first 20 jobs and a token for the next page
  bauplan job ls --limit 20 -O json
"))]
pub(crate) struct JobLsArgs {
    /// Show jobs from all users
    #[arg(short, long)]
    pub all: bool,
    /// Maximum number of jobs to return
    #[arg(
        short = 'n',
        long,
        default_value_t = 10,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub limit: u32,
    /// Continue from the `pagination_token` of a previous `-O json` output
    #[arg(long)]
    pub pagination_token: Option<String>,
    /// Use UTC for date display
    #[arg(short = 'z', long)]
    pub utc: bool,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Get job details
  bauplan job get e6b14740-5f6d-41eb-98b7-dc6ca5e23df8

  # Get the job and its tasks as JSON
  bauplan job get e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 -O json
"))]
pub(crate) struct JobGetArgs {
    /// Job id
    pub job_id: String,
    /// Use UTC for date display
    #[arg(short = 'z', long)]
    pub utc: bool,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Stop a running job
  bauplan job stop e6b14740-5f6d-41eb-98b7-dc6ca5e23df8
"))]
pub(crate) struct JobStopArgs {
    /// Job id
    pub job_id: String,
}

pub(crate) fn handle(cli: &Cli, args: JobArgs) -> anyhow::Result<()> {
    match args.command {
        JobCommand::Ls(args) => list_jobs(cli, args),
        JobCommand::Get(args) => get_job(cli, args),
        JobCommand::Stop(args) => cancel_job(cli, args),
    }
}

fn list_jobs(cli: &Cli, args: JobLsArgs) -> anyhow::Result<()> {
    let client = cli.jobs();
    let filters = JobFilters { owned: !args.all };
    let jobs = paginate(Some(args.limit), args.pagination_token, filters, |query| {
        client.list_jobs(query).map_err(api_error)
    })?;

    match cli.global.output {
        Output::Json => {
            let page = jobs.into_page()?;
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &page)?;
            writeln!(out)?;
        }
        Output::Tty => {
            let mut tw = TabWriter::new(anstream::stdout().lock()).ansi(true);
            writeln!(&mut tw, "ID\tKIND\tSTATUS\tCREATED\tFINISHED")?;
            for job in jobs {
                let job = job?;
                writeln!(
                    &mut tw,
                    "{}\t{}\t{}\t{}\t{}",
                    job.id,
                    kind(&job.details),
                    status(&job.status),
                    format_datetime(Some(job.created_at), args.utc, false),
                    format_datetime(job.finished_at, args.utc, true)
                )?;
            }

            tw.flush()?;
        }
    }

    Ok(())
}

fn get_job(cli: &Cli, JobGetArgs { job_id, utc }: JobGetArgs) -> anyhow::Result<()> {
    let result = cli.jobs().get_job(job_id).map_err(api_error)?;
    match cli.global.output {
        Output::Json => {
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &result)?;
            writeln!(out)?;
        }
        Output::Tty => {
            let job = result.job;
            let mut tw = TabWriter::new(anstream::stdout().lock())
                .ansi(true)
                .minwidth("Finished at".len());
            writeln!(&mut tw, "{GREEN}Job ID{GREEN:#}\t{}", job.id)?;
            writeln!(&mut tw, "{GREEN}Kind{GREEN:#}\t{}", kind(&job.details))?;
            writeln!(&mut tw, "{GREEN}Status{GREEN:#}\t{}", status(&job.status))?;
            if let JobStatus::Failed(failure) = &job.status {
                let reason = match failure {
                    JobFailure::Planning => "Planning error",
                    JobFailure::Task { .. } => "Task failed",
                    JobFailure::Internal => "Internal error",
                    JobFailure::Unknown(_) => "Unknown failure",
                };
                writeln!(&mut tw, "{GREEN}Failure{GREEN:#}\t{reason}")?;
            }
            writeln!(&mut tw, "{GREEN}Priority{GREEN:#}\t{}", job.priority)?;
            let base_commit = match &job.details {
                JobDetails::Run(run) => run.base_commit.as_ref(),
                JobDetails::Query(query) => query.base_commit.as_ref(),
                JobDetails::Unknown(_) => None,
            };
            if let Some(base) = base_commit {
                writeln!(&mut tw, "{GREEN}Catalog{GREEN:#}\t{}", base.catalog)?;
                writeln!(&mut tw, "{GREEN}Base commit{GREEN:#}\t{}", base.commit_hash)?;
            }
            writeln!(
                &mut tw,
                "{GREEN}Created at{GREEN:#}\t{}",
                format_datetime(Some(job.created_at), utc, false)
            )?;
            writeln!(
                &mut tw,
                "{GREEN}Deadline{GREEN:#}\t{}",
                format_datetime(job.deadline, utc, false)
            )?;
            writeln!(
                &mut tw,
                "{GREEN}Finished at{GREEN:#}\t{}",
                format_datetime(job.finished_at, utc, true)
            )?;
            writeln!(&mut tw, "{GREEN}Tasks{GREEN:#}\t{}", result.tasks.len())?;

            for diagnostic in &job.diagnostics {
                writeln!(&mut tw)?;
                print_diagnostic(&mut tw, diagnostic)?;
            }

            for task in result.tasks {
                let TaskStatus::Failed(failure) = task.status else {
                    continue;
                };
                let name = if task.description.is_empty() {
                    task.id
                } else {
                    task.description
                };
                writeln!(&mut tw, "\n{GREEN}Task{GREEN:#}\t{name}")?;
                let message = match failure {
                    TaskFailure::User { error } => {
                        print_diagnostic(&mut tw, &error)?;
                        continue;
                    }
                    TaskFailure::ExpectationFailed => "Expectation failed",
                    TaskFailure::Internal => "Internal error",
                    TaskFailure::Unknown(_) => "Unknown failure",
                };
                writeln!(&mut tw, "{GREEN}Error{GREEN:#}\t{message}")?;
            }

            tw.flush()?;
        }
    }

    Ok(())
}

fn cancel_job(cli: &Cli, JobStopArgs { job_id }: JobStopArgs) -> anyhow::Result<()> {
    let job = cli.jobs().cancel_job(job_id).map_err(api_error)?;
    match cli.global.output {
        Output::Json => {
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &job)?;
            writeln!(out)?;
        }
        Output::Tty => eprintln!("Job {} is {}.", job.id, status(&job.status)),
    }

    Ok(())
}

fn kind(details: &JobDetails) -> &'static str {
    match details {
        JobDetails::Run(_) => "run",
        JobDetails::Query(_) => "query",
        JobDetails::Unknown(_) => "unknown",
    }
}

fn status(status: &JobStatus) -> &'static str {
    match status {
        JobStatus::Running => "running",
        JobStatus::Cancelling => "cancelling",
        JobStatus::Completed => "completed",
        JobStatus::Failed(_) => "failed",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Unknown(_) => "unknown",
    }
}

fn print_diagnostic(out: &mut impl Write, diagnostic: &Diagnostic) -> std::io::Result<()> {
    let severity = match diagnostic.kind {
        Severity::Error => "Error",
        Severity::Warning => "Warning",
        Severity::Tip => "Tip",
    };
    writeln!(out, "{GREEN}{severity}{GREEN:#}\t{}", diagnostic.message)?;
    for source in &diagnostic.source {
        if source.filepath.as_os_str().is_empty() {
            continue;
        }
        write!(out, "{GREEN}Source{GREEN:#}\t{}", source.filepath.display())?;
        if !source.label.is_empty() {
            write!(out, " ({})", source.label)?;
        }
        writeln!(out)?;
    }
    if let Some(help) = &diagnostic.help {
        writeln!(out, "{GREEN}Help{GREEN:#}\t{help}")?;
    }
    Ok(())
}
