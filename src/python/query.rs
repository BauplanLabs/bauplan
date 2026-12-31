//! Query operations.

mod stream;

use std::{
    fs::File,
    path::{Path, PathBuf},
};

use arrow::json::{ArrayWriter, LineDelimitedWriter, WriterBuilder};
use arrow_array::{RecordBatch, RecordBatchReader, RecordBatchWriter};
use bauplan_api::gropius::client::ClientError;
use bauplan_api::job::{GetTaskOutputLocationError, Job, JobRequest, JobWithTasks, QuerySpec};
use bauplan_api::model::CatalogContext;
use pyo3::{
    exceptions::{PyTimeoutError, PyValueError},
    prelude::*,
};
use pyo3_arrow::PyRecordBatchReader;
use tempfile::NamedTempFile;

use super::Client;
use super::exceptions::{QueryResultError, api_error, api_error_ref};
use super::job::{PyJobWithTasks, check_interrupt, completed_job, with_job};
pub(crate) use stream::QueryResult;

type Batches = Box<dyn RecordBatchReader + Send>;

fn results_error(err: anyhow::Error, job: JobWithTasks) -> PyErr {
    if let Some(api) = err.downcast_ref::<ClientError<GetTaskOutputLocationError>>() {
        let exception = api_error_ref(api);
        let _ = Python::attach(|py| exception.add_note(py, err.to_string()));
        return with_job(exception, job);
    }

    if err.is::<tokio::time::error::Elapsed>()
        || err
            .downcast_ref::<bauplan_longbow::Error>()
            .is_some_and(bauplan_longbow::Error::is_timeout)
    {
        let exception = PyTimeoutError::new_err(format!("{err}: timed out opening the stream"));
        return with_job(exception, job);
    }

    let err = match err.downcast::<PyErr>() {
        Ok(exception) => return exception,
        Err(err) => err,
    };
    match Python::attach(|py| PyJobWithTasks::new(py, job)) {
        Ok(job) => PyErr::new::<QueryResultError, _>((format!("{err:#}"), job)),
        Err(err) => err,
    }
}

impl Client {
    #[allow(clippy::too_many_arguments)]
    fn run_query(
        &self,
        query: &str,
        r#ref: String,
        namespace: Option<String>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<(JobWithTasks, Batches)> {
        if max_rows == Some(0) {
            return Err(PyValueError::new_err("max_rows must be positive"));
        }

        let request = JobRequest {
            spec: QuerySpec {
                sql: query.to_owned(),
                context: CatalogContext {
                    catalog: self.profile.catalog.clone(),
                    r#ref,
                    namespace,
                },
                cache,
            },
            priority,
            timeout_seconds,
        };
        let client = self.jobs();
        let mut job = match client.create_query_job(request) {
            Ok(job) => job,
            Err(err) => {
                check_interrupt(&client, None)?;
                return Err(api_error(err));
            }
        };
        let interrupt = |job: &Job| {
            check_interrupt(&client, Some(job))?;
            Ok(())
        };
        let result = crate::job::poll(&client, &mut job, |job| interrupt(&job.job));
        let job = completed_job(job, result)?;
        let result = crate::query::open_results(&client, &job, max_rows, interrupt);
        Python::attach(|py| py.check_signals())?;
        match result {
            Ok(batches) => Ok((job, batches)),
            Err(err) => Err(results_error(err, job)),
        }
    }
}

fn write_file(
    path: PathBuf,
    query: impl FnOnce() -> PyResult<(JobWithTasks, Batches)>,
    write: impl FnOnce(&mut File, Batches) -> anyhow::Result<()>,
) -> PyResult<PathBuf> {
    let mut file = NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
    let (job, batches) = query()?;
    if let Err(err) = write(file.as_file_mut(), batches) {
        return Err(results_error(err, job));
    }
    Python::attach(|py| py.check_signals())?;
    file.persist(&path)
        .map_err(|err| with_job(err.error.into(), job))?;
    Ok(path)
}

fn write_batches(batches: Batches, mut writer: impl RecordBatchWriter) -> anyhow::Result<()> {
    for batch in batches {
        Python::attach(|py| py.check_signals())?;
        writer.write(&batch?)?;
    }
    writer.close()?;
    Ok(())
}

#[pymethods]
impl Client {
    /// Execute a SQL query and return its job and an Arrow stream.
    ///
    /// ```python
    /// import bauplan
    ///
    /// client = bauplan.Client()
    /// result = client.query("SELECT avg(Age) AS average_age FROM bauplan.titanic", ref="main")
    /// print(result.job.id)
    /// table = result.to_arrow().read_all()
    /// ```
    ///
    /// Parameters:
    ///     query: The SQL query to execute. Column and table names are case-sensitive.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     namespace: The namespace for unqualified table names. Defaults to `bauplan`.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     A `bauplan.QueryResult`. The stream can be consumed once.
    ///
    /// Raises:
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.JobFailedError`: if the query fails during execution.
    ///     `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
    ///     `bauplan.exceptions.QueryResultError`: if the query completed but we can't open the result stream.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    ///     `ValueError`: if `max_rows` is zero.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "QueryResult")]
    #[allow(clippy::too_many_arguments)]
    fn query(
        &self,
        py: Python<'_>,
        query: &str,
        r#ref: String,
        namespace: Option<String>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<QueryResult> {
        let (job, batches) = py.detach(|| {
            self.run_query(
                query,
                r#ref,
                namespace,
                cache,
                max_rows,
                priority,
                timeout_seconds,
            )
        })?;

        let job = PyJobWithTasks::new(py, job)?;
        Ok(QueryResult::new(job, batches))
    }
}

#[pymethods]
impl Client {
    /// Execute a SQL query and return the results as a generator, where each row is
    /// a Python dictionary.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// # query the table and iterate through the results one row at a time
    /// res = client.query_to_generator(
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    /// )
    ///
    /// for row in res:
    ///     ... # handle results
    /// ```
    ///
    /// Parameters:
    ///     query: The SQL query to execute. Column and table names are case-sensitive.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     namespace: The namespace for unqualified table names. Defaults to `bauplan`.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    ///
    /// Yields:
    ///     A dictionary representing a row of query results.
    ///
    /// Raises:
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.JobFailedError`: if the query fails during execution.
    ///     `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
    ///     `bauplan.exceptions.QueryResultError`: if the query completed but its results cannot be read.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    ///     `ValueError`: if `max_rows` is zero.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "typing.Iterator[dict[str, typing.Any]]")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_generator(
        &self,
        py: Python<'_>,
        query: &str,
        r#ref: String,
        namespace: Option<String>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<Py<PyAny>> {
        let (job, batches) = py.detach(|| {
            self.run_query(
                query,
                r#ref,
                namespace,
                cache,
                max_rows,
                priority,
                timeout_seconds,
            )
        })?;
        let job = PyJobWithTasks::new(py, job)?;
        let reader = PyRecordBatchReader::new(batches)
            .into_pyarrow(py)
            .inspect_err(|err| {
                let _ = err.value(py).setattr("job", &job);
            })?;
        Ok(py
            .import("bauplan._query")?
            .call_method1("rows", (reader, job))?
            .unbind())
    }

    /// Export the results of a SQL query to a file in Parquet format.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// client.query_to_parquet_file(
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    ///     path='/tmp/out.parquet',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     query: The SQL query to execute. Column and table names are case-sensitive.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     path: The path of the Parquet file to write.
    ///     namespace: The namespace for unqualified table names. Defaults to `bauplan`.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     The path of the file written.
    ///
    /// Raises:
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.JobFailedError`: if the query fails during execution.
    ///     `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
    ///     `bauplan.exceptions.QueryResultError`: if the query completed but we can't read or export its results.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    ///     `ValueError`: if `max_rows` is zero.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        path: "str | pathlib.Path",
        namespace: "str | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_parquet_file(
        &self,
        py: Python<'_>,
        query: &str,
        r#ref: String,
        path: PathBuf,
        namespace: Option<String>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<PathBuf> {
        py.detach(|| {
            let execute = || {
                self.run_query(
                    query,
                    r#ref,
                    namespace,
                    cache,
                    max_rows,
                    priority,
                    timeout_seconds,
                )
            };
            write_file(path, execute, |file, batches| {
                let writer = parquet::arrow::ArrowWriter::try_new(file, batches.schema(), None)?;
                write_batches(batches, writer)
            })
        })
    }

    /// Export the results of a SQL query to a file in CSV format.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// client.query_to_csv_file(
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    ///     path='/tmp/out.csv',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     query: The SQL query to execute. Column and table names are case-sensitive.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     path: The path of the CSV file to write.
    ///     namespace: The namespace for unqualified table names. Defaults to `bauplan`.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     The path of the file written.
    ///
    /// Raises:
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.JobFailedError`: if the query fails during execution.
    ///     `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
    ///     `bauplan.exceptions.QueryResultError`: if the query completed but we can't read or export its results.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    ///     `ValueError`: if `max_rows` is zero.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        path: "str | pathlib.Path",
        namespace: "str | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_csv_file(
        &self,
        py: Python<'_>,
        query: &str,
        r#ref: String,
        path: PathBuf,
        namespace: Option<String>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<PathBuf> {
        py.detach(|| {
            let execute = || {
                self.run_query(
                    query,
                    r#ref,
                    namespace,
                    cache,
                    max_rows,
                    priority,
                    timeout_seconds,
                )
            };
            write_file(path, execute, |file, batches| {
                let mut writer = arrow::csv::Writer::new(file);
                // Arrow writes the header on the first batch, so we pass an empty
                // one in case the query returns no rows.
                writer.write(&RecordBatch::new_empty(batches.schema()))?;
                write_batches(batches, writer)
            })
        })
    }

    /// Export the results of a SQL query to a file in JSON format.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// client.query_to_json_file(
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    ///     path='/tmp/out.json',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     query: The SQL query to execute. Column and table names are case-sensitive.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     path: The path of the JSON file to write.
    ///     file_format: The output format, either `"json"` or `"jsonl"`.
    ///     namespace: The namespace for unqualified table names. Defaults to `bauplan`.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     The path of the file written.
    ///
    /// Raises:
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.JobFailedError`: if the query fails during execution.
    ///     `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
    ///     `bauplan.exceptions.QueryResultError`: if the query completed but we can't read or export its results.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    ///     `ValueError`: if `max_rows` is zero.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        path: "str | pathlib.Path",
        file_format: "Literal['json', 'jsonl']" = "json",
        namespace: "str | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_json_file(
        &self,
        py: Python<'_>,
        query: &str,
        r#ref: String,
        path: PathBuf,
        file_format: &str,
        namespace: Option<String>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<PathBuf> {
        if !matches!(file_format, "json" | "jsonl") {
            return Err(PyValueError::new_err(format!(
                "file_format must be 'json' or 'jsonl', got '{file_format}'"
            )));
        }
        py.detach(|| {
            let execute = || {
                self.run_query(
                    query,
                    r#ref,
                    namespace,
                    cache,
                    max_rows,
                    priority,
                    timeout_seconds,
                )
            };
            write_file(path, execute, |file, batches| {
                let builder = WriterBuilder::new().with_explicit_nulls(true);
                if file_format == "jsonl" {
                    let writer: LineDelimitedWriter<_> = builder.build(file);
                    write_batches(batches, writer)
                } else {
                    let writer: ArrayWriter<_> = builder.build(file);
                    write_batches(batches, writer)
                }
            })
        })
    }
}
