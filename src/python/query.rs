//! Query operations.

mod stream;

use std::{collections::HashMap, path::PathBuf};

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, SchemaRef};
use bauplan_api::job::JobWithTasks;
use futures::stream::BoxStream;
use pyo3::{exceptions::PyNotImplementedError, prelude::*};

use super::Client;
use super::job::PyJobWithTasks;
pub(crate) use stream::QueryResult;

type Batches = BoxStream<'static, Result<RecordBatch, ArrowError>>;

impl Client {
    #[expect(unused_variables)]
    #[allow(clippy::too_many_arguments)]
    fn run_query(
        &self,
        query: &str,
        r#ref: String,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<(JobWithTasks, SchemaRef, Batches)> {
        Err(PyNotImplementedError::new_err(
            "query is not implemented yet",
        ))
    }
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
    ///     parameters: Values to bind to the SQL placeholders.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return. If `None`, no limit is applied.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     A `bauplan.QueryResult`. The stream can be consumed once.
    ///
    /// Raises:
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.BauplanQueryError`: if the query fails during execution.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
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
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<QueryResult> {
        let (job, schema, batches) = py.detach(|| {
            self.run_query(
                query,
                r#ref,
                namespace,
                parameters,
                cache,
                max_rows,
                priority,
                timeout_seconds,
            )
        })?;

        let job = PyJobWithTasks::new(py, job)?;
        Ok(QueryResult::new(job, schema, batches))
    }
}

#[pymethods]
#[expect(unused_variables)]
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
    ///     parameters: Values to bind to the SQL placeholders.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return. If `None`, no limit is applied.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    ///
    /// Yields:
    ///     A dictionary representing a row of query results.
    ///
    /// Raises:
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.BauplanQueryError`: if the query fails during execution.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "typing.Iterator[dict[str, typing.Any]]")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_generator(
        &self,
        query: &str,
        r#ref: String,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "query_to_generator is not implemented yet",
        ))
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
    ///     parameters: Values to bind to the SQL placeholders.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return. If `None`, no limit is applied.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     The path of the file written.
    ///
    /// Raises:
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.BauplanQueryError`: if the query fails during execution.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        path: "str | pathlib.Path",
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_parquet_file(
        &self,
        query: &str,
        r#ref: String,
        path: PathBuf,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<PathBuf> {
        Err(PyNotImplementedError::new_err(
            "query_to_parquet_file is not implemented yet",
        ))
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
    ///     parameters: Values to bind to the SQL placeholders.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return. If `None`, no limit is applied.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     The path of the file written.
    ///
    /// Raises:
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.BauplanQueryError`: if the query fails during execution.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        path: "str | pathlib.Path",
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_csv_file(
        &self,
        query: &str,
        r#ref: String,
        path: PathBuf,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<PathBuf> {
        Err(PyNotImplementedError::new_err(
            "query_to_csv_file is not implemented yet",
        ))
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
    ///     parameters: Values to bind to the SQL placeholders.
    ///     cache: Whether to use cached query results.
    ///     max_rows: The maximum number of rows to return. If `None`, no limit is applied.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
    ///     timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
    /// Returns:
    ///     The path of the file written.
    ///
    /// Raises:
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.BauplanQueryError`: if the query fails during execution.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (
        query: "str",
        r#ref: "str",
        *,
        path: "str | pathlib.Path",
        file_format: "Literal['json', 'jsonl']" = "json",
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
        cache: "bool" = true,
        max_rows: "int | None" = None,
        priority: "int" = 7,
        timeout_seconds: "int | None" = 600,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_json_file(
        &self,
        query: &str,
        r#ref: String,
        path: PathBuf,
        file_format: &str,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        max_rows: Option<u64>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<PathBuf> {
        Err(PyNotImplementedError::new_err(
            "query_to_json_file is not implemented yet",
        ))
    }
}
