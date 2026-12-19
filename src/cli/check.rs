use std::path::PathBuf;

use crate::cli::{CliExamples, KeyValue};

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Check the project in the current directory
  bauplan check

  # Check the project on a specific branch with a parameter
  bauplan check --ref main --param env=prod
"))]
pub(crate) struct CheckArgs {
    /// Path to the root Bauplan project directory
    #[arg(short, long, default_value = ".")]
    pub project_dir: PathBuf,
    /// Branch, tag or full commit hash to check against [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Namespace for unqualified table names [default: bauplan]
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Set a project parameter. Format: key=value. Can be used multiple times.
    #[arg(long, action = clap::ArgAction::Append)]
    pub param: Vec<KeyValue>,
    /// Exclude expectations from the plan
    #[arg(long)]
    pub skip_expectations: bool,
}
