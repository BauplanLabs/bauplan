use std::path::PathBuf;

use crate::cli::{KeyValue, Priority};

#[derive(Debug, clap::Args)]
#[command(after_long_help = crate::cli::CliExamples("
  # Run query inline
  bauplan query \"SELECT * FROM raw_data.customers LIMIT 10\"

  # Run query from file
  bauplan query --file query.sql

  # Run query with no row limit
  bauplan query --all-rows \"SELECT COUNT(*) FROM raw_data.orders\"

  # Run query on specific branch
  bauplan query --ref main \"SELECT * FROM my_table\"

  # Run query in specific namespace
  bauplan query --namespace raw_data \"SELECT * FROM customers LIMIT 5\"

  # Run query with full output (no truncation)
  bauplan query --no-trunc \"SELECT * FROM wide_table\"
"))]
pub(crate) struct QueryArgs {
    /// SQL query in the DataFusion dialect. Column and table names are case-sensitive
    pub sql: Option<String>,
    /// Branch, tag or full commit hash to run the query against [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Namespace to run the query in
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Read query from file
    #[arg(short, long, conflicts_with = "sql")]
    pub file: Option<PathBuf>,
    /// Disable caching.
    #[arg(long)]
    pub no_cache: bool,
    /// Limit number of returned rows. (use --all-rows to disable this)
    #[arg(long, default_value_t = 10)]
    pub max_rows: u64,
    /// Do not limit returned rows. Supersedes --max-rows
    #[arg(long)]
    pub all_rows: bool,
    /// Do not truncate output
    #[arg(long)]
    pub no_trunc: bool,
    /// Set a query parameter. Format: key=value. Can be used multiple times.
    #[arg(long, action = clap::ArgAction::Append)]
    pub param: Vec<KeyValue>,
    /// Set the job priority (1-10, where 10 is highest priority)
    #[arg(long, default_value = "7")]
    pub priority: Priority,
    /// How long the job may take, in seconds
    #[arg(
        long,
        default_value = "600",
        default_value_if("no_timeout", "true", None)
    )]
    pub timeout_seconds: Option<u32>,
    /// Run without a deadline
    #[arg(long, conflicts_with = "timeout_seconds")]
    pub no_timeout: bool,
}
