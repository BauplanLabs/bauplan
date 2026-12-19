use std::{fmt::Write as _, io::Write, path::PathBuf};

use anyhow::bail;
use arrow::json::{ArrayWriter, WriterBuilder};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_array::RecordBatchReader;
use arrow_schema::ArrowError;
use bauplan_api::arrow_schema::ArrowSchema;
use bauplan_api::gropius::client::ClientError;
use bauplan_api::job::{CreateQueryJobError, Job, JobDetails, JobRequest, QuerySpec};
use bauplan_api::model::CatalogContext;
use tabwriter::TabWriter;

use crate::cli::{Cli, Output, Priority, api_error, job};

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
    /// Maximum number of rows to return. Use --all-rows for no limit
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    pub max_rows: u64,
    /// Do not limit returned rows. Supersedes --max-rows
    #[arg(long)]
    pub all_rows: bool,
    /// Do not truncate output
    #[arg(long)]
    pub no_trunc: bool,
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

pub(crate) fn handle(cli: &Cli, args: QueryArgs) -> anyhow::Result<()> {
    let sql = match (args.sql, args.file) {
        (Some(sql), None) => sql,
        (None, Some(path)) => std::fs::read_to_string(path)?,
        _ => bail!("specify either inline SQL or --file"),
    };
    let at_ref = args.r#ref.as_deref().unwrap_or(cli.active_branch());
    let request = JobRequest {
        spec: QuerySpec {
            sql,
            context: CatalogContext {
                catalog: cli.profile.catalog.clone(),
                r#ref: at_ref.to_owned(),
                namespace: args.namespace,
            },
            cache: !args.no_cache,
        },
        priority: args.priority.0,
        timeout_seconds: args.timeout_seconds,
    };
    let client = &cli.jobs();
    let check_interrupt = job::interrupt_handler(client)?;
    let job = match client.create_query_job(request) {
        Ok(job) => job,
        Err(ClientError::Api(err @ CreateQueryJobError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(at_ref, err));
        }
        Err(err) => {
            if let ClientError::Api(CreateQueryJobError::PlanningFailed { diagnostics, .. }) = &err
            {
                job::print_diagnostics(diagnostics)?;
            }
            return Err(api_error(err));
        }
    };
    let limit = (!args.all_rows).then_some(args.max_rows);
    let (job, batches) = bauplan::query::results(client, job, limit, check_interrupt)?;
    job::print_diagnostics(&job.job.diagnostics)?;
    match cli.global.output {
        Output::Tty => print_tty(batches, !args.no_trunc),
        Output::Json => print_json(batches, &job.job),
    }
}

fn print_tty(batches: impl RecordBatchReader, truncate: bool) -> anyhow::Result<()> {
    const TRUNCATE_TO_COLUMN_WIDTH: usize = 32;

    let mut stdout = std::io::stdout().lock();

    // Print the schema.
    {
        let mut tw = TabWriter::new(&mut stdout);

        writeln!(tw, "COLUMN\tTYPE\tNULLABLE")?;
        for field in batches.schema().fields() {
            writeln!(
                tw,
                "{}\t{}\t{}",
                field.name(),
                field.data_type(),
                field.is_nullable()
            )?;
        }

        tw.flush()?;
        writeln!(stdout)?;
    }

    // Track if we truncated any values, so we can print a helpful note at the end.
    let mut truncation_occurred = false;
    let mut header_printed = false;
    let mut tw = TabWriter::new(&mut stdout);
    let mut buf = String::new();

    for batch in batches {
        let batch = batch?;
        let schema = batch.schema();
        if schema.fields().is_empty() {
            writeln!(tw, "No columns to display.")?;
            return Ok(());
        }

        tw.flush()?;
        if !header_printed && batch.num_rows() > 0 {
            header_printed = true;

            let mut headers = schema.fields().iter().map(|f| f.name());
            write!(tw, "{}", headers.next().unwrap())?;
            for header in headers {
                write!(tw, "\t{}", header)?;
            }

            writeln!(tw)?;
        }

        let columns = batch.columns();
        let options = FormatOptions::default().with_null("(null)");
        let formatters: Vec<_> = columns
            .iter()
            .map(|col| ArrayFormatter::try_new(col.as_ref(), &options))
            .collect::<Result<_, _>>()?;

        for row in 0..batch.num_rows() {
            for (i, formatter) in formatters.iter().enumerate() {
                if i > 0 {
                    write!(tw, "\t")?;
                }

                let value = formatter.value(row);
                if truncate {
                    buf.clear();

                    write!(buf, "{value}")?;
                    if buf.len() > TRUNCATE_TO_COLUMN_WIDTH {
                        truncation_occurred = true;
                        write!(
                            tw,
                            "{}...",
                            &buf[..buf.floor_char_boundary(TRUNCATE_TO_COLUMN_WIDTH - 3)]
                        )?;
                    } else {
                        write!(tw, "{buf}")?;
                    }
                } else {
                    write!(tw, "{value}")?;
                }
            }

            writeln!(tw)?;
        }
    }

    tw.flush()?;

    if !header_printed {
        eprintln!("No results!");
    }

    if truncation_occurred {
        eprintln!("\nNote: some values were truncated. Use --no-trunc to see full values.");
    }

    Ok(())
}

fn print_json(batches: impl RecordBatchReader, job: &Job) -> anyhow::Result<()> {
    let base_commit = match &job.details {
        JobDetails::Query(query) => query.base_commit.as_ref(),
        _ => None,
    };
    let schema = ArrowSchema::from(batches.schema().as_ref());
    let mut stdout = std::io::stdout().lock();

    write!(stdout, r#"{{"job_id":"#)?;
    serde_json::to_writer(&mut stdout, &job.id)?;
    write!(stdout, r#","base_commit":"#)?;
    serde_json::to_writer(&mut stdout, &base_commit)?;
    write!(stdout, r#","schema":"#)?;
    serde_json::to_writer(&mut stdout, &schema)?;
    write!(stdout, r#","results":"#)?;

    let mut writer: ArrayWriter<_> = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build(&mut stdout);
    // Let main handle a broken pipe on stdout, but propagate errors from the reader.
    let write_error = |err| match err {
        ArrowError::IoError(_, err) => anyhow::Error::from(err),
        _ => err.into(),
    };
    for batch in batches {
        writer.write(&batch?).map_err(write_error)?;
    }

    writer.finish().map_err(write_error)?;
    writeln!(stdout, "}}")?;

    Ok(())
}
