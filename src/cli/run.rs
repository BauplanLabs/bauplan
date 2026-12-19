use std::io::{Write as _, stderr};
use std::path::PathBuf;

use anyhow::bail;
use bauplan::run::LogLine;
use bauplan_api::gropius::client::ClientError;
use bauplan_api::job::{
    CreateRunJobError, JobFailure, JobRequest, JobStatus, JobWithTasks, RunSpec, TaskStatus,
};
use bauplan_api::model::{CatalogContext, CommitOptions};

use crate::cli::{Cli, KeyValue, Output, Priority, api_error, job, parameter};

#[derive(Debug, clap::Args)]
#[command(after_long_help = crate::cli::CliExamples("
  # Run pipeline in current directory
  bauplan run

  # Dry run without materializing models
  bauplan run --dry-run

  # Preview intermediate results
  bauplan run --preview

  # Run without expectations
  bauplan run --skip-expectations

  # Run on specific branch with parameters
  bauplan run --ref main --param env=prod

  # Run in background
  bauplan run --detach
"))]
pub(crate) struct RunArgs {
    /// Path to the root Bauplan project directory.
    #[arg(short, long, default_value = ".")]
    pub project_dir: PathBuf,
    /// Branch to run the project on [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Namespace for unqualified table names [default: bauplan]
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Disable caching.
    #[arg(long)]
    pub no_cache: bool,
    /// Include a preview of intermediate results in the task logs.
    #[arg(long)]
    pub preview: bool,
    /// Dry run the job without materializing any models.
    #[arg(long)]
    pub dry_run: bool,
    /// Run without executing expectations.
    #[arg(long)]
    pub skip_expectations: bool,
    /// Set a project parameter. Format: key=value. Can be used multiple times.
    #[arg(long, action = clap::ArgAction::Append)]
    pub param: Vec<KeyValue>,
    /// Return immediately without streaming task logs
    #[arg(short, long)]
    pub detach: bool,
    /// Optional commit message
    #[arg(long)]
    pub commit_message: Option<String>,
    /// Require this full commit hash at submission and when merging the run
    #[arg(long, value_name = "HASH")]
    pub expected_head: Option<String>,
    /// Set the job priority (1-10, where 10 is highest priority)
    #[arg(long, default_value = "5")]
    pub priority: Priority,
    /// How long the job may take, in seconds
    #[arg(
        long,
        default_value = "3600",
        default_value_if("no_timeout", "true", None)
    )]
    pub timeout_seconds: Option<u32>,
    /// Run without a deadline
    #[arg(long, conflicts_with = "timeout_seconds")]
    pub no_timeout: bool,
}

pub(crate) fn handle(cli: &Cli, args: RunArgs) -> anyhow::Result<()> {
    let project = parameter::load_project(&args.project_dir)?;
    let branch = args.r#ref.as_deref().unwrap_or(cli.active_branch());
    let request = JobRequest {
        spec: RunSpec {
            context: CatalogContext {
                catalog: cli.profile.catalog.clone(),
                r#ref: branch.to_owned(),
                namespace: args.namespace,
            },
            parameters: parameter::resolve_parameters(&project, args.param)?,
            cache: !args.no_cache,
            dry_run: args.dry_run,
            skip_expectations: args.skip_expectations,
            preview: args.preview,
            live: !args.detach && cli.global.output == Output::Tty,
            commit: CommitOptions {
                message: args.commit_message,
                expected_head: args.expected_head,
            },
        },
        priority: args.priority.0,
        timeout_seconds: args.timeout_seconds,
    };

    let (boundary, parts) = bauplan::run::body(&project, request)?;
    let client = cli.jobs();
    let check_interrupt = job::interrupt_handler(&client)?;
    let job = match client.create_run_job(&boundary, parts) {
        Ok(job) => job,
        Err(ClientError::Api(err @ CreateRunJobError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(branch, err));
        }
        Err(err) => {
            if let ClientError::Api(CreateRunJobError::PlanningFailed { diagnostics, .. }) = &err {
                job::print_diagnostics(diagnostics)?;
            }
            return Err(api_error(err));
        }
    };

    let output = cli.global.output;
    if args.detach {
        check_interrupt(&job.job)?;
        return job::print_job(&job, output, false);
    }

    let mut last_completed = None;
    let on_poll = |job: &JobWithTasks| {
        check_interrupt(&job.job)?;
        if output == Output::Tty {
            let completed = job
                .tasks
                .iter()
                .filter(|task| matches!(task.status, TaskStatus::Completed | TaskStatus::Cached))
                .count();
            if last_completed != Some(completed) {
                let _ = writeln!(
                    stderr().lock(),
                    "Job {}: {completed}/{} tasks completed",
                    job.job.id,
                    job.tasks.len()
                );
                last_completed = Some(completed);
            }
        }
        Ok(())
    };
    let job = bauplan::run::wait(&client, job, on_poll, print_log)?;

    job::print_job(&job, output, false)?;
    match job.job.status {
        JobStatus::Completed => Ok(()),
        JobStatus::Failed(JobFailure::MergeConflict) => {
            bail!(
                "run {} failed to merge into '{branch}' due to conflicts",
                job.job.id
            )
        }
        JobStatus::Failed(JobFailure::BranchHeadChanged) => {
            bail!(
                "run {} failed because the head of '{branch}' changed",
                job.job.id
            )
        }
        JobStatus::Failed(_) => bail!("run {} failed", job.job.id),
        JobStatus::Cancelled => bail!("run {} was cancelled", job.job.id),
        JobStatus::Running | JobStatus::Unknown(_) => {
            bail!("could not confirm whether run {} succeeded", job.job.id)
        }
    }
}

fn print_log(id: &str, line: LogLine<'_>) -> anyhow::Result<()> {
    let (stream, text) = match line {
        LogLine::Stdout(s) => ("stdout", s),
        LogLine::Stderr(s) => ("stderr", s),
    };
    let text = text.trim_end_matches(['\r', '\n']);
    writeln!(stderr().lock(), "[{id}] [{stream}] {text}")?;
    Ok(())
}
