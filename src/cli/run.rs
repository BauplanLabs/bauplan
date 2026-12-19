use std::path::PathBuf;

use crate::cli::{KeyValue, Priority};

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
    pub project_dir: Option<PathBuf>,
    /// Branch, tag or full commit hash to run the project against [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Namespace for unqualified table names [default: bauplan]
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Disable caching.
    #[arg(long)]
    pub no_cache: bool,
    /// Preview intermediate results.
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
    /// Run the job in the background instead of streaming logs
    #[arg(short, long)]
    pub detach: bool,
    /// Optional commit message
    #[arg(long)]
    pub commit_message: Option<String>,
    /// Commit only if the branch head is still at this full commit hash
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
