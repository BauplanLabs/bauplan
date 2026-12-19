use std::{
    io::{Write as _, stdout},
    path::PathBuf,
};

use crate::cli::{Cli, KeyValue, Output, Priority, api_error, color::*, paginate::paginate};
use anyhow::bail;
use bauplan_api::arrow_schema::{ArrowField, ArrowTimeUnit, ArrowType};
use bauplan_api::gropius::client::ClientError;
use bauplan_api::model::{self, AtCommit};
use bauplan_api::table::{
    CloneTableBody, CloneTableError, CreateTableBody, CreateTableError, CreateTableKind,
    DeleteTableBody, DeleteTableError, GetTableError, ListTablesError, PartitionField,
    PartitionTransform, RenameTableBody, RenameTableError, Table, TableFilters, TableKind,
};
use indicatif::HumanBytes;
use tabwriter::TabWriter;

#[derive(Debug, clap::Args)]
pub(crate) struct TableArgs {
    #[command(subcommand)]
    pub command: TableCommand,
}

#[derive(Debug, clap::Subcommand)]
pub(crate) enum TableCommand {
    /// List all available tables
    #[clap(alias = "list")]
    Ls(TableLsArgs),
    /// Get information about a table
    Get(TableGetArgs),
    /// Drop a table from the data catalog (does not free up storage)
    #[clap(alias = "delete", alias = "drop")]
    Rm(TableRmArgs),
    /// Rename a table, or move it to another namespace
    Rename(TableRenameArgs),
    /// Create a new table
    Create(TableCreateArgs),
    /// Create a plan for a new table
    CreatePlan(TableCreatePlanArgs),
    /// Apply a table create plan manually
    CreatePlanApply(TableCreatePlanApplyArgs),
    /// Create an external read-only Iceberg table from existing data without any copies
    CreateExternal(TableCreateExternalArgs),
    /// Import data to an existing table. Use `bauplan table create` to create the table first
    Import(TableImportArgs),
    /// Clone a table without copying its data
    Clone(TableCloneArgs),
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # List tables on active branch
  bauplan table ls

  # List tables from specific branch
  bauplan table ls --ref main

  # List the tables in raw whose name ends with events
  bauplan table ls --namespace '^raw$' --name 'events$'

  # Get the first 20 table names and the commit hash as JSON
  bauplan table ls --limit 20 -O json
"))]
pub(crate) struct TableLsArgs {
    /// Filter by the full name of the table, `namespace.table`. Use `^` and `$`
    /// to anchor it to the start or the end
    #[arg(short, long)]
    pub name: Option<String>,
    /// Filter by namespace, together with `--name`. Use `^` and `$` to anchor
    /// it to the start or the end
    #[arg(long)]
    pub namespace: Option<String>,
    /// Branch, tag or full commit hash to list the tables from [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Limit the number of tables to show
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    pub limit: Option<u32>,
    /// Continue from the `pagination_token` of a previous `-O json` output. Pass
    /// its `commit_hash` as `--ref` to read the same state
    #[arg(long)]
    pub pagination_token: Option<String>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Get table info from active branch
  bauplan table get raw_data.customers

  # Get table info from specific branch
  bauplan table get raw_data.customers --ref main

  # Get the schema and metadata as JSON
  bauplan table get raw_data.customers -O json

  # Show the dates in UTC
  bauplan table get raw_data.customers --utc
"))]
pub(crate) struct TableGetArgs {
    /// Table name, `namespace.table`
    pub table_name: String,
    /// Branch, tag or full commit hash to get the table from [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Use UTC for date display
    #[arg(short = 'z', long)]
    pub utc: bool,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Delete table from active branch
  bauplan table rm raw_data.old_table

  # Delete from specific branch
  bauplan table rm raw_data.old_table --branch main

  # Conditionally delete
  bauplan table rm raw_data.maybe_table --if-exists
"))]
pub(crate) struct TableRmArgs {
    /// Table name, `namespace.table`
    pub table_name: String,
    /// Branch to delete the table from [default: active branch]
    #[arg(short, long)]
    pub branch: Option<String>,
    /// Do not fail if the table does not exist
    #[arg(long)]
    pub if_exists: bool,
    /// Optional commit message
    #[arg(long)]
    pub commit_message: Option<String>,
    /// Delete only if the branch head is still at this full commit hash
    #[arg(long, value_name = "HASH")]
    pub expected_head: Option<String>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Rename a table on the active branch
  bauplan table rename raw_data.events raw_data.events_v1

  # Move a table to another namespace, which must exist
  bauplan table rename raw_data.events staging.events
"))]
pub(crate) struct TableRenameArgs {
    /// Table name, `namespace.table`
    pub table_name: String,
    /// New table name, `namespace.table`
    pub new_table_name: String,
    /// Branch to rename the table on [default: active branch]
    #[arg(short, long)]
    pub branch: Option<String>,
    /// Optional commit message
    #[arg(long)]
    pub commit_message: Option<String>,
    /// Rename only if the branch head is still at this full commit hash
    #[arg(long, value_name = "HASH")]
    pub expected_head: Option<String>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Create table from S3 data
  bauplan table create customers --search-uri \"s3://mybucket/customers/*.parquet\" --namespace raw_data

  # Create table with partitioning
  bauplan table create orders --search-uri \"s3://mybucket/orders/*.parquet\" --partitioned-by date_column

  # Create table on specific branch
  bauplan table create products --search-uri \"s3://mybucket/products/*.parquet\" --branch main

  # Replace existing table
  bauplan table create customers --search-uri \"s3://mybucket/customers/*.parquet\" --replace
"))]
pub(crate) struct TableCreateArgs {
    /// Name of the table to create
    pub table_name: String,
    /// Branch to create the table in [default: active branch]
    #[arg(short, long)]
    pub branch: Option<String>,
    /// Namespace for the table
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// URI pattern for parquet files to import (e.g. s3://bucket/path/*)
    #[arg(long)]
    pub search_uri: url::Url,
    /// Partition the table by the given columns
    #[arg(long)]
    pub partitioned_by: Option<String>,
    /// Replace the existing table, if it exists
    #[arg(short, long)]
    pub replace: bool,
    /// Extra arguments as key=value pairs (repeatable)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub arg: Vec<KeyValue>,
    /// Set the job priority (1-10, where 10 is highest priority)
    #[arg(long)]
    pub priority: Option<Priority>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Create plan and save to file
  bauplan table create-plan customers --search-uri \"s3://mybucket/customers/*.parquet\" --save-plan plan.yaml

  # Create plan without saving
  bauplan table create-plan products --search-uri \"s3://mybucket/products/*.parquet\"
"))]
pub(crate) struct TableCreatePlanArgs {
    /// Name of the table to create
    pub table_name: String,
    /// Branch to create the table in [default: active branch]
    #[arg(short, long)]
    pub branch: Option<String>,
    /// Namespace for the table
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// URI pattern for parquet files to import (e.g. s3://bucket/path/*)
    #[arg(long)]
    pub search_uri: url::Url,
    /// Partition the table by the given columns
    #[arg(long)]
    pub partitioned_by: Option<String>,
    /// Replace the existing table, if it exists
    #[arg(short, long)]
    pub replace: bool,
    /// A filename to write the plan to
    #[arg(short = 'p', long)]
    pub save_plan: Option<PathBuf>,
    /// Extra arguments as key=value pairs (repeatable)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub arg: Vec<KeyValue>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Apply previously created plan
  bauplan table create-plan-apply --plan plan.yaml
"))]
pub(crate) struct TableCreatePlanApplyArgs {
    /// Path to a plan YAML file; reads from stdin if not provided
    #[arg(long)]
    pub plan: Option<String>,
    /// Extra arguments as key=value pairs (repeatable)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub arg: Vec<KeyValue>,
    /// Set the job priority (1-10, where 10 is highest priority)
    #[arg(long)]
    pub priority: Option<Priority>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Create external table from Iceberg metadata
  bauplan table create-external raw_data.events --metadata-location s3://bucket/metadata.json

  # Create external table from parquet files
  bauplan table create-external events --search-pattern \"s3://bucket/data/*.parquet\" --namespace raw_data

  # Create external table with multiple search patterns
  bauplan table create-external events --search-pattern \"s3://bucket/2024/*.parquet\" --search-pattern \"s3://bucket/2025/*.parquet\" --namespace raw_data

  # Create and overwrite existing table
  bauplan table create-external events --search-pattern \"s3://bucket/data/*.parquet\" --overwrite
"))]
pub(crate) struct TableCreateExternalArgs {
    /// Name of the external table to create, the full `namespace.table` with --metadata-location
    pub table_name: String,
    /// Branch to create the table in [default: active branch]
    #[arg(short, long)]
    pub branch: Option<String>,
    /// Namespace for the table (only for parquet mode)
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Location of the Iceberg metadata file (e.g., s3://bucket/metadata.json)
    #[arg(long, conflicts_with_all = ["namespace", "overwrite", "detach", "arg", "priority"])]
    pub metadata_location: Option<String>,
    /// Create only if the branch head is still at this full commit hash (only with --metadata-location)
    #[arg(
        long,
        value_name = "HASH",
        requires = "metadata_location",
        conflicts_with = "search_pattern"
    )]
    pub expected_head: Option<String>,
    /// Search pattern for parquet files (e.g., s3://bucket/2025/*.parquet). Can be specified multiple times.
    #[arg(long, action = clap::ArgAction::Append, conflicts_with = "metadata_location")]
    pub search_pattern: Vec<String>,
    /// Overwrite the table if it already exists (only for parquet mode)
    #[arg(long)]
    pub overwrite: bool,
    /// Run the job in the background (only for parquet mode)
    #[arg(short, long)]
    pub detach: bool,
    /// Extra arguments as key=value pairs, repeatable (only for parquet mode)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub arg: Vec<KeyValue>,
    /// Set the job priority (1-10, where 10 is highest priority) (only for parquet mode)
    #[arg(long)]
    pub priority: Option<Priority>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Import data to existing table
  bauplan table import customers --search-uri \"s3://bucket/customers/new_data/*.parquet\"

  # Import with continue on error flag
  bauplan table import events --search-uri \"s3://bucket/events/*.parquet\" --continue-on-error

  # Import in best-effort mode (ignore new columns)
  bauplan table import products --search-uri \"s3://bucket/products/*.parquet\" --best-effort

  # Import in background
  bauplan table import logs --search-uri \"s3://bucket/logs/*.parquet\" --detach
"))]
pub(crate) struct TableImportArgs {
    /// Name of table where data will be imported into
    pub table_name: String,
    /// Branch to import into [default: active branch]
    #[arg(short, long)]
    pub branch: Option<String>,
    /// Namespace for the table
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Uri search string e.g s3://bucket/path/a/*
    #[arg(long)]
    pub search_uri: url::Url,
    /// Don't fail the command even if 1/N files fails to import
    #[arg(long)]
    pub continue_on_error: bool,
    /// Force importing of files without checking what was already imported. This will likely result in duplicate rows being imported
    #[arg(long)]
    pub import_duplicate_files: bool,
    /// Ignore source columns that are not in the table schema instead of failing the import
    #[arg(long)]
    pub best_effort: bool,
    /// Run the job in the background
    #[arg(short, long)]
    pub detach: bool,
    /// Extra arguments as key=value pairs (repeatable)
    #[arg(short, long, action = clap::ArgAction::Append)]
    pub arg: Vec<KeyValue>,
    /// Set the job priority (1-10, where 10 is highest priority)
    #[arg(long)]
    pub priority: Option<Priority>,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Clone a table from main onto the active branch
  bauplan table clone raw_data.customers staging.customers --from-ref main

  # Restore a table on a specific branch from a tag
  bauplan table clone raw_data.customers raw_data.customers --from-ref v1.0 --into-branch username.dev_branch --replace
"))]
pub(crate) struct TableCloneArgs {
    /// Source table, `namespace.table`
    pub from_table: String,
    /// Destination table, `namespace.table`
    pub into_table: String,
    /// Branch, tag or full commit hash to take the table from
    #[arg(long)]
    pub from_ref: String,
    /// Branch to clone the table into [default: active branch]
    #[arg(short, long)]
    pub into_branch: Option<String>,
    /// Replace the destination table if it exists
    #[arg(long)]
    pub replace: bool,
    /// Optional commit message
    #[arg(long)]
    pub commit_message: Option<String>,
    /// Clone only if the branch head is still at this full commit hash
    #[arg(long, value_name = "HASH")]
    pub expected_head: Option<String>,
}

pub(crate) fn handle(cli: &Cli, args: TableArgs) -> anyhow::Result<()> {
    match args.command {
        TableCommand::Ls(args) => handle_list_tables(cli, args),
        TableCommand::Get(args) => handle_get_table(cli, args),
        TableCommand::Rm(args) => handle_delete_table(cli, args),
        TableCommand::Rename(args) => handle_rename_table(cli, args),
        TableCommand::Create(_) => bail!("table create is not implemented yet"),
        TableCommand::CreatePlan(_) => bail!("table create-plan is not implemented yet"),
        TableCommand::CreatePlanApply(_) => bail!("table create-plan-apply is not implemented yet"),
        TableCommand::CreateExternal(mut args) => match args.metadata_location.take() {
            Some(location) => handle_create_external_from_metadata(cli, args, location),
            None => bail!("creating an external table from Parquet is not implemented yet"),
        },
        TableCommand::Import(_) => bail!("table import is not implemented yet"),
        TableCommand::Clone(args) => handle_clone_table(cli, args),
    }
}

fn handle_list_tables(
    cli: &Cli,
    TableLsArgs {
        name,
        namespace,
        r#ref,
        limit,
        pagination_token,
    }: TableLsArgs,
) -> anyhow::Result<()> {
    let at_ref = r#ref.as_deref().unwrap_or(cli.active_branch());

    let client = cli.tables();
    let mut commit_hash = None;
    let filters = TableFilters { name, namespace };
    let tables = paginate(limit, pagination_token, filters, |query| {
        // The first request may have passed a branch or tag name, so we use the resolved hash of the
        // commit for subsequent requests. This prevents an issue where the branch or tag moves during
        // pagination (which is stateless on the server side).
        let at = commit_hash.as_deref().unwrap_or(at_ref);
        let path = (cli.profile.catalog.clone(), at.to_owned());
        match client.list_tables(path, query) {
            Ok(page) => {
                commit_hash.get_or_insert(page.commit_hash);
                Ok(page.inner)
            }
            Err(ClientError::Api(err @ ListTablesError::RefNotFound { .. })) => {
                Err(cli.with_active_branch_tip(at_ref, err))
            }
            Err(err) => Err(api_error(err)),
        }
    })?;

    match cli.global.output {
        Output::Json => {
            let page = AtCommit {
                inner: tables.into_page()?,
                commit_hash: commit_hash.unwrap_or_default(),
            };
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &page)?;
            writeln!(out)?;
        }
        Output::Tty => {
            let mut tw = TabWriter::new(stdout().lock());
            writeln!(&mut tw, "NAME")?;
            for table in tables {
                writeln!(&mut tw, "{}", table?.name)?;
            }

            tw.flush()?;
        }
    }

    Ok(())
}

/// Condense documentation into a single cell, cut at the first newline or at a fixed character
/// count, whichever comes first. Anything dropped is marked with `...`; the full text is available
/// from `--output json`.
fn doc_summary(doc: Option<&str>) -> (bool, String) {
    let Some(doc) = clean_doc(doc) else {
        return (false, "-".to_string());
    };

    // Tabs are expanded because the tab writer reads them as cell separators.
    // Expand to 2 spaces to concisely distinguish from other spaces.
    let (first_line, remaining_lines) = doc.split_once('\n').unwrap_or((doc, ""));
    let first_line = first_line.trim_end().replace('\t', "  ");

    const TRUNCATE_WIDTH: usize = 32;

    // The cell holds the whole doc only if nothing follows the first line and
    // that line fits.
    if remaining_lines.is_empty() && first_line.chars().count() <= TRUNCATE_WIDTH {
        return (false, first_line);
    }

    // Otherwise return the first line truncated
    let truncated_doc = format!(
        "{}...",
        first_line
            .chars()
            .take(TRUNCATE_WIDTH - 3)
            .collect::<String>()
            .trim_end()
    );

    (true, truncated_doc)
}

fn handle_get_table(
    cli: &Cli,
    TableGetArgs {
        table_name,
        r#ref,
        utc,
    }: TableGetArgs,
) -> anyhow::Result<()> {
    let at_ref = r#ref.as_deref().unwrap_or(cli.active_branch());

    let path = (cli.profile.catalog.clone(), at_ref.to_owned(), table_name);
    let table = match cli.tables().get_table(path) {
        Ok(table) => table,
        Err(ClientError::Api(err @ GetTableError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(at_ref, err));
        }
        Err(err) => return Err(api_error(err)),
    };

    match cli.global.output {
        Output::Json => {
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &table)?;
            writeln!(out)?;
        }
        Output::Tty => print_table(&table.inner, &table.commit.hash, utc)?,
    }

    Ok(())
}

fn print_table(table: &Table, commit_hash: &str, utc: bool) -> anyhow::Result<()> {
    let kind = match &table.kind {
        TableKind::IcebergManaged { .. } => "iceberg",
        TableKind::IcebergExternal { .. } => "iceberg (external)",
        TableKind::IcebergExternalParquet { .. } => "parquet (external)",
        TableKind::Unknown(_) => "unknown",
    };

    let dash = format!("{DIM}-{DIM:#}");

    let mut out = anstream::stdout().lock();
    let mut tw = TabWriter::new(&mut out).ansi(true);
    writeln!(&mut tw, "{GREEN}Name{GREEN:#}\t{}", table.name)?;
    writeln!(&mut tw, "{GREEN}Kind{GREEN:#}\t{kind}")?;
    writeln!(&mut tw, "{GREEN}Commit{GREEN:#}\t{commit_hash}")?;
    match table.records {
        Some(records) => writeln!(&mut tw, "{GREEN}Records{GREEN:#}\t{records}")?,
        None => writeln!(&mut tw, "{GREEN}Records{GREEN:#}\t{dash}")?,
    }
    match table.size {
        Some(size) => writeln!(&mut tw, "{GREEN}Size{GREEN:#}\t{}", HumanBytes(size))?,
        None => writeln!(&mut tw, "{GREEN}Size{GREEN:#}\t{dash}")?,
    }
    writeln!(
        &mut tw,
        "{GREEN}Created at{GREEN:#}\t{}",
        format_datetime(table.created_at, utc, true)
    )?;
    writeln!(
        &mut tw,
        "{GREEN}Updated at{GREEN:#}\t{}",
        format_datetime(Some(table.updated_at), utc, true)
    )?;
    tw.flush()?;

    if let Some(doc) = clean_doc(table.doc.as_deref()) {
        writeln!(out)?;
        for line in doc.lines() {
            writeln!(out, "    {line}")?;
        }
    }

    writeln!(out)?;
    let mut tw = TabWriter::new(&mut out);
    writeln!(&mut tw, "COLUMN\tTYPE\tNULLABLE\tDOC")?;
    let mut is_truncated = false;
    for column in &table.columns {
        let (is_doc_truncated, doc) = doc_summary(column.metadata.get("doc").map(String::as_str));
        is_truncated |= is_doc_truncated;
        writeln!(
            &mut tw,
            "{}\t{}\t{}\t{doc}",
            column.name,
            DisplayType(&column.data_type),
            column.nullable
        )?;
    }

    tw.flush()?;

    if !table.partitions.is_empty() {
        writeln!(out)?;
        let mut tw = TabWriter::new(&mut out);
        writeln!(&mut tw, "PARTITION\tTRANSFORM")?;
        for PartitionField { name, transform } in &table.partitions {
            writeln!(&mut tw, "{name}\t{}", DisplayTransform(transform))?;
        }

        tw.flush()?;
    }

    if is_truncated {
        eprintln!("\nNote: some documentation was truncated. Use `-O json` to see it in full.");
    }

    Ok(())
}

/// A partition transform, like `day` or `bucket[16]`.
struct DisplayTransform<'a>(&'a PartitionTransform);

impl std::fmt::Display for DisplayTransform<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            PartitionTransform::Identity => write!(f, "identity"),
            PartitionTransform::Year => write!(f, "year"),
            PartitionTransform::Month => write!(f, "month"),
            PartitionTransform::Day => write!(f, "day"),
            PartitionTransform::Hour => write!(f, "hour"),
            PartitionTransform::Bucket(n) => write!(f, "bucket[{n}]"),
            PartitionTransform::Truncate(n) => write!(f, "truncate[{n}]"),
            PartitionTransform::Void => write!(f, "void"),
            PartitionTransform::Unknown(serde_json::Value::String(name)) => write!(f, "{name}"),
            PartitionTransform::Unknown(value) => write!(f, "{value}"),
        }
    }
}

/// An arrow type by its wire name, with the parameters and the nested
/// fields spelled out, like `timestamp[us, tz=UTC]` or `list<item: int64>`.
struct DisplayType<'a>(&'a ArrowType);

impl std::fmt::Display for DisplayType<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            ArrowType::Timestamp { unit, tz } => {
                write!(f, "timestamp[{}", DisplayTimeUnit(unit))?;
                if let Some(tz) = tz {
                    write!(f, ", tz={tz}")?;
                }

                write!(f, "]")
            }
            ArrowType::Time32(unit) => write!(f, "time32[{}]", DisplayTimeUnit(unit)),
            ArrowType::Time64(unit) => write!(f, "time64[{}]", DisplayTimeUnit(unit)),
            ArrowType::Duration(unit) => write!(f, "duration[{}]", DisplayTimeUnit(unit)),
            ArrowType::FixedSizeBinary(size) => write!(f, "fixed_size_binary[{size}]"),
            ArrowType::Decimal32 { precision, scale } => {
                write!(f, "decimal32({precision}, {scale})")
            }
            ArrowType::Decimal64 { precision, scale } => {
                write!(f, "decimal64({precision}, {scale})")
            }
            ArrowType::Decimal128 { precision, scale } => {
                write!(f, "decimal128({precision}, {scale})")
            }
            ArrowType::Decimal256 { precision, scale } => {
                write!(f, "decimal256({precision}, {scale})")
            }
            ArrowType::List(field) => write!(f, "list<{}>", DisplayField(field)),
            ArrowType::LargeList(field) => write!(f, "large_list<{}>", DisplayField(field)),
            ArrowType::ListView(field) => write!(f, "list_view<{}>", DisplayField(field)),
            ArrowType::LargeListView(field) => {
                write!(f, "large_list_view<{}>", DisplayField(field))
            }
            ArrowType::FixedSizeList { field, size } => {
                write!(f, "fixed_size_list<{}>[{size}]", DisplayField(field))
            }
            ArrowType::Map { entries, .. } => write!(f, "map<{}>", DisplayType(&entries.data_type)),
            ArrowType::Struct(fields) => {
                write!(f, "struct<")?;
                for (i, field) in fields.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", DisplayField(field))?;
                }
                write!(f, ">")
            }
            other => match serde_json::to_value(other) {
                Ok(serde_json::Value::String(name)) => write!(f, "{name}"),
                Ok(value) => write!(f, "{value}"),
                Err(_) => Err(std::fmt::Error),
            },
        }
    }
}

struct DisplayField<'a>(&'a ArrowField);

impl std::fmt::Display for DisplayField<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.0.name, DisplayType(&self.0.data_type))
    }
}

struct DisplayTimeUnit<'a>(&'a ArrowTimeUnit);

impl std::fmt::Display for DisplayTimeUnit<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            ArrowTimeUnit::Second => write!(f, "s"),
            ArrowTimeUnit::Millisecond => write!(f, "ms"),
            ArrowTimeUnit::Microsecond => write!(f, "us"),
            ArrowTimeUnit::Nanosecond => write!(f, "ns"),
        }
    }
}

fn handle_delete_table(
    cli: &Cli,
    TableRmArgs {
        table_name,
        branch,
        if_exists,
        commit_message,
        expected_head,
    }: TableRmArgs,
) -> anyhow::Result<()> {
    let branch = branch.as_deref().unwrap_or(cli.active_branch());

    let path = (
        cli.profile.catalog.clone(),
        branch.to_owned(),
        table_name.clone(),
    );
    let body = DeleteTableBody {
        commit: model::CommitOptions {
            message: commit_message,
            expected_head,
        },
    };

    let commit = match cli.tables().delete_table(path, Some(body)) {
        Ok(commit) => commit,
        Err(ClientError::Api(err @ DeleteTableError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(branch, err));
        }
        Err(ClientError::Api(err @ DeleteTableError::TableNotFound { .. })) if if_exists => {
            eprintln!("{err}");
            return Ok(());
        }
        Err(err) => return Err(api_error(err)),
    };

    eprintln!("Deleted table \"{table_name}\" (commit {})", commit.hash);

    if cli.global.output == Output::Json {
        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, &commit)?;
        writeln!(out)?;
    }

    Ok(())
}

fn handle_rename_table(
    cli: &Cli,
    TableRenameArgs {
        table_name,
        new_table_name,
        branch,
        commit_message,
        expected_head,
    }: TableRenameArgs,
) -> anyhow::Result<()> {
    let branch = branch.as_deref().unwrap_or(cli.active_branch());

    let path = (
        cli.profile.catalog.clone(),
        branch.to_owned(),
        table_name.clone(),
    );
    let body = RenameTableBody {
        name: new_table_name,
        commit: model::CommitOptions {
            message: commit_message,
            expected_head,
        },
    };

    let renamed = match cli.tables().rename_table(path, body) {
        Ok(renamed) => renamed,
        Err(ClientError::Api(err @ RenameTableError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(branch, err));
        }
        Err(err) => return Err(api_error(err)),
    };

    if renamed.inner.name != table_name {
        eprintln!(
            "Renamed table \"{table_name}\" to \"{}\" (commit {})",
            renamed.inner.name, renamed.commit.hash
        );
    }

    if cli.global.output == Output::Json {
        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, &renamed)?;
        writeln!(out)?;
    }

    Ok(())
}

fn handle_create_external_from_metadata(
    cli: &Cli,
    TableCreateExternalArgs {
        table_name,
        branch,
        expected_head,
        ..
    }: TableCreateExternalArgs,
    metadata_location: String,
) -> anyhow::Result<()> {
    let branch = branch.as_deref().unwrap_or(cli.active_branch());

    let path = (cli.profile.catalog.clone(), branch.to_owned());
    let body = CreateTableBody {
        name: table_name,
        kind: CreateTableKind::IcebergExternal { metadata_location },
        commit: model::CommitOptions {
            message: None,
            expected_head,
        },
    };

    let created = match cli.tables().create_table(path, body) {
        Ok(created) => created,
        Err(ClientError::Api(err @ CreateTableError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(branch, err));
        }
        Err(err) => return Err(api_error(err)),
    };

    eprintln!(
        "Created external table \"{}\" (commit {})",
        created.inner.name, created.commit.hash
    );

    if cli.global.output == Output::Json {
        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, &created)?;
        writeln!(out)?;
    }

    Ok(())
}

fn handle_clone_table(
    cli: &Cli,
    TableCloneArgs {
        from_table,
        into_table,
        from_ref,
        into_branch,
        replace,
        commit_message,
        expected_head,
    }: TableCloneArgs,
) -> anyhow::Result<()> {
    let into_branch = into_branch.as_deref().unwrap_or(cli.active_branch());

    let path = (cli.profile.catalog.clone(), into_branch.to_owned());
    let body = CloneTableBody {
        name: into_table,
        from_ref: from_ref.clone(),
        from_table: from_table.clone(),
        replace,
        commit: model::CommitOptions {
            message: commit_message,
            expected_head,
        },
    };

    let cloned = match cli.tables().clone_table(path, body) {
        Ok(cloned) => cloned,
        Err(ClientError::Api(err @ CloneTableError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(into_branch, err));
        }
        Err(err) => return Err(api_error(err)),
    };

    eprintln!(
        "Cloned table \"{from_table}\" from \"{from_ref}\" to \"{}\" on \"{into_branch}\" (commit {})",
        cloned.inner.name, cloned.commit.hash
    );

    if cli.global.output == Output::Json {
        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, &cloned)?;
        writeln!(out)?;
    }

    Ok(())
}

/// Trims `doc_str` and downgrades to `None` if whitespace-only
fn clean_doc(doc_str: Option<&str>) -> Option<&str> {
    doc_str.map(str::trim).filter(|doc| !doc.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tabs from a model are expanded before the catalog stores them, so we
    /// unit test the behavior.
    #[test]
    fn doc_summary_expands_tabs() {
        assert_eq!(
            doc_summary(Some("Fare\tbefore tax.")),
            (false, "Fare  before tax.".to_string())
        );
    }
}
