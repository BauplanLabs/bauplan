use anyhow::bail;
use clap::ValueEnum;

use crate::cli::color::CliExamples;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum JobKindArg {
    Run,
    Query,
    ImportPlanCreate,
    ImportPlanApply,
    TablePlanCreate,
    TablePlanApply,
    TableImport,
    ExternalTableCreate,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum JobStatusArg {
    NotStarted,
    Running,
    Complete,
    Abort,
    Fail,
}

#[derive(Debug, clap::Args)]
pub(crate) struct JobArgs {
    #[command(subcommand)]
    pub command: JobCommand,
}

#[derive(Debug, clap::Subcommand)]
pub(crate) enum JobCommand {
    /// List all available jobs
    #[clap(alias = "list")]
    Ls(JobLsArgs),
    /// Get information about a job
    Get(JobGetArgs),
    /// Get logs for a job
    Logs(JobLogsArgs),
    /// Stop a job
    Stop(JobStopArgs),
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # List recent jobs for current user
  bauplan job ls

  # List more jobs
  bauplan job ls --max-count 20

  # List all jobs from all users
  bauplan job ls --all-users --max-count 50

  # Filter by status
  bauplan job ls --status running

  # Filter by job kind
  bauplan job ls --kind run --kind query

  # Filter by specific user
  bauplan job ls --user username

  # Filter by date range
  bauplan job ls --created-after 2024-01-01 --created-before 2024-01-31

  # Filter by job ID
  bauplan job ls --id abc123 --id def456

  # Filter failed jobs
  bauplan job ls --status fail --max-count 10
"))]
pub(crate) struct JobLsArgs {
    /// Show jobs from all users, not just your own
    #[arg(long)]
    pub all_users: bool,
    /// Filter by job ID (can be specified multiple times)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub id: Vec<String>,
    /// Filter by username (can be specified multiple times)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub user: Vec<String>,
    /// Filter by job kind
    #[arg(short, long, ignore_case = true, action = clap::ArgAction::Append)]
    pub kind: Vec<JobKindArg>,
    /// Filter by status
    #[arg(short, long, ignore_case = true, action = clap::ArgAction::Append)]
    pub status: Vec<JobStatusArg>,
    /// Filter jobs created after this date (e.g., 2024-01-15 or 2024-01-15T10:30:00Z)
    #[arg(long)]
    pub created_after: Option<String>,
    /// Filter jobs created before this date (e.g., 2024-01-15 or 2024-01-15T23:59:59Z)
    #[arg(long)]
    pub created_before: Option<String>,
    /// Maximum number of jobs to return (max: 500)
    #[arg(short = 'n', long, visible_alias = "limit", default_value = "10")]
    pub max_count: i32,
    /// Use UTC for date parsing and display
    #[arg(short = 'z', long)]
    pub utc: bool,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Get job details
  bauplan job get abc123def456
"))]
pub(crate) struct JobGetArgs {
    /// Job id
    pub job_id: String,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Get job logs
  bauplan job logs abc123def456

  # Get all logs including system logs
  bauplan job logs abc123def456 --all --system
"))]
pub(crate) struct JobLogsArgs {
    /// Job id
    pub job_id: String,
    /// Include system logs
    #[arg(long)]
    pub system: bool,
    /// Include all logs
    #[arg(long)]
    pub all: bool,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Stop a running job
  bauplan job stop abc123def456
"))]
pub(crate) struct JobStopArgs {
    /// Job id
    pub job_id: String,
}

pub(crate) fn handle(args: JobArgs) -> anyhow::Result<()> {
    match args.command {
        JobCommand::Ls(_) => bail!("job ls is not implemented yet"),
        JobCommand::Get(_) => bail!("job get is not implemented yet"),
        JobCommand::Logs(_) => bail!("job logs is not implemented yet"),
        JobCommand::Stop(_) => bail!("job stop is not implemented yet"),
    }
}
