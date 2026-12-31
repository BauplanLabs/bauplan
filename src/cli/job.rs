mod task;

use std::{
    io::{self, Write, stdout},
    path::{self, PathBuf},
    process,
    sync::mpsc,
};

use anyhow::Context as _;
use bauplan::diagnostic::{write_diagnostic, write_job_diagnostics};
use bauplan_api::diagnostic::Diagnostic;
use bauplan_api::job::{
    Job, JobApiClient, JobDetails, JobFailure, JobFilters, JobStatus, JobWithTasks,
};
use tabwriter::TabWriter;
use tempfile::NamedTempFile;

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
    /// Get information about a job or one of its tasks
    Get(JobGetArgs),
    /// Print logs for one task (--task-id) or all tasks (--all)
    Logs(JobLogsArgs),
    /// Get a presigned URL for a run's code snapshot or download it as a ZIP file
    Snapshot(JobSnapshotArgs),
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
  # Get job details and list its tasks
  bauplan job get e6b14740-5f6d-41eb-98b7-dc6ca5e23df8

  # Get a task's status, timing and resource usage
  bauplan job get e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 --task-id 0b96b008-c2d4-456e-bb42-0536ffa3cf82

  # Get the job and its tasks as JSON
  bauplan job get e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 -O json
"))]
pub(crate) struct JobGetArgs {
    /// Job id
    pub job_id: String,
    /// Show only the specified task
    #[arg(long)]
    pub task_id: Option<String>,
    /// Use UTC for date display
    #[arg(short = 'z', long)]
    pub utc: bool,
}

// Require --all explicitly because each task needs a separate request and two downloads.
#[derive(Debug, clap::Args)]
#[command(group(clap::ArgGroup::new("scope").required(true).args(["task_id", "all"])))]
#[command(after_long_help = CliExamples("
  # Print logs for a task listed by bauplan job get
  bauplan job logs e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 --task-id 0b96b008-c2d4-456e-bb42-0536ffa3cf82

  # Print all task logs, prefixed with the task ID and stream
  bauplan job logs e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 --all

  # Get the task ID, stream and message for each line as JSON
  bauplan job logs e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 --all -O json
"))]
pub(crate) struct JobLogsArgs {
    /// Job id
    pub job_id: String,
    /// Print only this task's stdout followed by its stderr
    #[arg(long)]
    pub task_id: Option<String>,
    /// Print logs for all tasks in start order, stdout before stderr
    #[arg(short, long)]
    pub all: bool,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Print the presigned URL
  bauplan job snapshot e6b14740-5f6d-41eb-98b7-dc6ca5e23df8

  # Get the URL and its expiration time as JSON
  bauplan job snapshot e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 -O json

  # Download the snapshot
  bauplan job snapshot e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 --save snapshot.zip

  # Download the snapshot and print its path and size as JSON
  bauplan job snapshot e6b14740-5f6d-41eb-98b7-dc6ca5e23df8 --save snapshot.zip -O json
"))]
pub(crate) struct JobSnapshotArgs {
    /// Job id
    pub job_id: String,
    /// Save the ZIP archive to a file instead of printing the URL
    #[arg(short, long, value_name = "FILE")]
    pub save: Option<PathBuf>,
    /// Overwrite the file if it already exists
    #[arg(long, requires = "save")]
    pub overwrite: bool,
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
        JobCommand::Logs(args) => task::logs(cli, args),
        JobCommand::Snapshot(args) => get_job_snapshot(cli, args),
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

fn get_job(cli: &Cli, args: JobGetArgs) -> anyhow::Result<()> {
    let mut result = cli.jobs().get_job(args.job_id).map_err(api_error)?;
    if let Some(task_id) = args.task_id {
        let task = result
            .tasks
            .iter()
            .find(|task| task.id == task_id)
            .with_context(|| format!("Task '{task_id}' not found in job '{}'.", result.job.id))?;
        return task::print_task(task, cli.global.output, args.utc);
    }

    task::sort_by_start_time(&mut result.tasks);
    print_job(&result, cli.global.output, args.utc)?;
    if cli.global.output == Output::Tty && !result.tasks.is_empty() {
        task::print_tasks(&result.tasks, args.utc)?;
    }

    Ok(())
}

pub(super) fn print_job(result: &JobWithTasks, output: Output, utc: bool) -> anyhow::Result<()> {
    match output {
        Output::Json => {
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, result)?;
            writeln!(out)?;
        }
        Output::Tty => {
            let job = &result.job;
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
                    JobFailure::MergeConflict => "Merge conflict",
                    JobFailure::BranchHeadChanged => "Branch head changed",
                    JobFailure::Unknown(_) => "Unknown failure",
                };
                writeln!(&mut tw, "{GREEN}Failure{GREEN:#}\t{reason}")?;
            }
            writeln!(&mut tw, "{GREEN}Priority{GREEN:#}\t{}", job.priority)?;
            let base_commit = match &job.details {
                JobDetails::Run(run) => {
                    let branch = &run.spec.context.r#ref;
                    if !branch.is_empty() {
                        writeln!(&mut tw, "{GREEN}Branch{GREEN:#}\t{branch}")?;
                    }
                    run.base_commit.as_ref()
                }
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

            write_job_diagnostics(&mut tw, result, GREEN)?;
            tw.flush()?;
        }
    }

    Ok(())
}

fn get_job_snapshot(cli: &Cli, args: JobSnapshotArgs) -> anyhow::Result<()> {
    let snapshot = cli
        .jobs()
        .get_job_snapshot(args.job_id)
        .map_err(api_error)?;
    let Some(file) = args.save else {
        let mut out = stdout().lock();
        match cli.global.output {
            Output::Json => {
                serde_json::to_writer(&mut out, &snapshot)?;
                writeln!(out)?;
            }
            Output::Tty => writeln!(out, "{}", snapshot.url)?,
        }

        return Ok(());
    };

    let path = path::absolute(file)?;
    let dir = path.parent().context("expected a file path")?;
    let mut tmp = NamedTempFile::new_in(dir)
        .with_context(|| format!("failed to create a file in {}", dir.display()))?;
    let mut body = bauplan::job::download_presigned(&cli.agent, &snapshot.url)
        .context("failed to download the snapshot")?;
    let size_bytes = io::copy(&mut body.as_reader(), &mut tmp)
        .with_context(|| format!("failed to download the snapshot to {}", path.display()))?;

    zip::ZipArchive::new(tmp.as_file_mut()).context("invalid snapshot ZIP archive")?;
    if args.overwrite {
        tmp.persist(&path)
    } else {
        tmp.persist_noclobber(&path)
    }
    .map_err(|err| err.error)
    .with_context(|| format!("failed to save the snapshot to {}", path.display()))?;

    match cli.global.output {
        Output::Json => {
            #[derive(serde::Serialize)]
            struct Download {
                path: PathBuf,
                size_bytes: u64,
            }

            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &Download { path, size_bytes })?;
            writeln!(out)?;
        }
        Output::Tty => eprintln!("Downloaded snapshot to {}", path.display()),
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
        JobStatus::Completed => "completed",
        JobStatus::Failed(_) => "failed",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Unknown(_) => "unknown",
    }
}

pub(super) fn print_diagnostics(diagnostics: &[Diagnostic]) -> std::io::Result<()> {
    let mut out = TabWriter::new(anstream::stderr().lock())
        .ansi(true)
        .minwidth("Warning".len());
    for (i, diagnostic) in diagnostics.iter().enumerate() {
        if i > 0 {
            writeln!(out)?;
        }
        write_diagnostic(&mut out, diagnostic, GREEN)?;
    }

    out.flush()
}

pub(super) fn interrupt_handler(
    client: &JobApiClient,
) -> anyhow::Result<impl Fn(&Job) -> anyhow::Result<()>> {
    // On the first Ctrl-C we ask the server to cancel the job, but if the
    // user presses Ctrl-C again we exit immediately.
    let (tx, rx) = mpsc::channel();
    let mut interrupt = Some(tx);
    ctrlc::set_handler(move || {
        if let Some(tx) = interrupt.take()
            && tx.send(()).is_ok()
        {
            return;
        }
        process::exit(130);
    })?;

    Ok(move |job: &Job| {
        if rx.try_recv().is_ok() {
            bauplan::job::cancel(client, job);
            process::exit(130);
        }
        Ok(())
    })
}
