use std::{fmt::Display, path::PathBuf};

use crate::cli::{KeyValue, Priority};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Preview {
    On,
    #[default]
    Off,
    Head,
    Tail,
}

impl Display for Preview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Preview::On => write!(f, "on"),
            Preview::Off => write!(f, "off"),
            Preview::Head => write!(f, "head"),
            Preview::Tail => write!(f, "tail"),
        }
    }
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = crate::cli::CliExamples("
  # Run pipeline in current directory
  bauplan run

  # Dry run without materializing models
  bauplan run --dry-run

  # Run with strict mode (the default) and preview
  bauplan run --preview head

  # Allow runtime warnings without failing the run
  bauplan run --no-strict

  # Run on specific branch with parameters
  bauplan run --ref main --param env=prod

  # Run in background
  bauplan run --detach
"))]
pub(crate) struct RunArgs {
    /// Path to the root Bauplan project directory.
    #[arg(short, long, default_value = ".")]
    pub project_dir: Option<PathBuf>,
    /// Ref or branch name from which to run the job [default: active branch]
    #[arg(short, long)]
    pub r#ref: Option<String>,
    /// Namespace to run the job in. If not set, the job will be run in the default namespace for the project.
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Disable caching.
    #[arg(long)]
    pub no_cache: bool,
    /// Set the preview mode.
    #[arg(long, default_value_t = Preview::default())]
    pub preview: Preview,
    /// Disable strict mode.
    #[arg(long)]
    pub no_strict: bool,
    /// Disable transactional execution.
    #[arg(long)]
    pub no_transaction: bool,
    /// Dry run the job without materializing any models.
    #[arg(long)]
    pub dry_run: bool,
    /// Set a parameter for the job. Format: key=value. Can be used multiple times.
    #[arg(long, action = clap::ArgAction::Append)]
    pub param: Vec<KeyValue>,
    /// Run the job in the background instead of streaming logs
    #[arg(short, long)]
    pub detach: bool,
    /// Extra arguments as key=value pairs (repeatable)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub arg: Vec<KeyValue>,
    /// Set the job priority (1-10, where 10 is highest priority)
    #[arg(long)]
    pub priority: Option<Priority>,
}
