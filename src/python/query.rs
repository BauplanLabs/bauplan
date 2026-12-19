//! Query operations.

use std::{collections::HashMap, path::PathBuf};

use pyo3::{exceptions::PyNotImplementedError, prelude::*};

use super::{Client, namespace::NamespaceArg, refs::RefArg};

#[pymethods]
#[expect(unused_variables)]
impl Client {
    /// Execute a SQL query and return the results as a pyarrow.Table.
    /// Note that this function uses Arrow also internally, resulting
    /// in a fast data transfer.
    ///
    /// If you prefer to return the results as a pandas DataFrame, use
    /// the `to_pandas` function of pyarrow.Table.
    ///
    /// ```python
    /// import bauplan
    ///
    /// client = bauplan.Client()
    ///
    /// # query the table and return result set as an arrow Table
    /// my_table = client.query(
    ///     query='SELECT avg(Age) as average_age FROM bauplan.titanic',
    ///     ref='my_ref_or_branch_name',
    /// )
    ///
    /// # efficiently cast the table to a pandas DataFrame
    /// df = my_table.to_pandas()
    /// ```
    ///
    /// Parameters:
    ///     query: The Bauplan query to execute.
    ///     ref: The ref, branch name or tag name to query from.
    ///     max_rows: The maximum number of rows to return; default: `None` (no limit).
    ///     cache: Whether to enable or disable caching for the query.
    ///     namespace: The Namespace to run the query in. If not set, the query will be run in the default namespace for your account.
    ///     args: Additional arguments to pass to the query (default: None).
    ///     priority: Optional job priority (1-10, where 10 is highest priority).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 600 seconds.
    /// Returns:
    ///     The query results as a `pyarrow.Table`.
    #[pyo3(signature = (
        query: "str",
        *,
        r#ref: "str | Ref | None" = None,
        max_rows: "int | None" = None,
        cache: "Literal['on', 'off'] | None" = None,
        namespace: "str | Namespace | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
    ) -> "pyarrow.Table")]
    #[allow(clippy::too_many_arguments)]
    fn query(
        &self,
        query: &str,
        r#ref: Option<RefArg>,
        max_rows: Option<u64>,
        cache: Option<&str>,
        namespace: Option<NamespaceArg>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "query is not implemented yet",
        ))
    }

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
    ///     query: The Bauplan query to execute.
    ///     ref: The ref, branch name or tag name to query from.
    ///     max_rows: The maximum number of rows to return; default: `None` (no limit).
    ///     cache: Whether to enable or disable caching for the query.
    ///     namespace: The Namespace to run the query in. If not set, the query will be run in the default namespace for your account.
    ///     args: Additional arguments to pass to the query (default: `None`).
    ///     priority: Optional job priority (1-10, where 10 is highest priority).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 600 seconds.
    ///
    /// Yields:
    ///     A dictionary representing a row of query results.
    #[pyo3(signature = (
        query: "str",
        *,
        r#ref: "str | Ref | None" = None,
        max_rows: "int | None" = None,
        cache: "Literal['on', 'off'] | None" = None,
        namespace: "str | Namespace | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
    ) -> "typing.Iterator[dict[str, typing.Any]]")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_generator(
        &self,
        query: &str,
        r#ref: Option<RefArg>,
        max_rows: Option<u64>,
        cache: Option<&str>,
        namespace: Option<NamespaceArg>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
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
    /// # query the table and iterate through the results one row at a time
    /// client.query_to_parquet_file(
    ///     path='/tmp/out.parquet',
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     path: The name or path of the file parquet to write the results to.
    ///     query: The Bauplan query to execute.
    ///     ref: The ref, branch name or tag name to query from.
    ///     max_rows: The maximum number of rows to return; default: `None` (no limit).
    ///     cache: Whether to enable or disable caching for the query.
    ///     namespace: The Namespace to run the query in. If not set, the query will be run in the default namespace for your account.
    ///     args: Additional arguments to pass to the query (default: None).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 600 seconds.
    /// Returns:
    ///     The path of the file written.
    #[pyo3(signature = (
        path: "str | pathlib.Path",
        query: "str",
        *,
        r#ref: "str | Ref | None" = None,
        max_rows: "int | None" = None,
        cache: "Literal['on', 'off'] | None" = None,
        namespace: "str | Namespace | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_parquet_file(
        &self,
        path: PathBuf,
        query: &str,
        r#ref: Option<RefArg>,
        max_rows: Option<u64>,
        cache: Option<&str>,
        namespace: Option<NamespaceArg>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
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
    /// # query the table and iterate through the results one row at a time
    /// client.query_to_csv_file(
    ///     path='/tmp/out.csv',
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     path: The name or path of the file csv to write the results to.
    ///     query: The Bauplan query to execute.
    ///     ref: The ref, branch name or tag name to query from.
    ///     max_rows: The maximum number of rows to return; default: `None` (no limit).
    ///     cache: Whether to enable or disable caching for the query.
    ///     namespace: The Namespace to run the query in. If not set, the query will be run in the default namespace for your account.
    ///     args: Additional arguments to pass to the query (default: None).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 600 seconds.
    /// Returns:
    ///     The path of the file written.
    #[pyo3(signature = (
        path: "str | pathlib.Path",
        query: "str",
        *,
        r#ref: "str | Ref | None" = None,
        max_rows: "int | None" = None,
        cache: "Literal['on', 'off'] | None" = None,
        namespace: "str | Namespace | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_csv_file(
        &self,
        path: PathBuf,
        query: &str,
        r#ref: Option<RefArg>,
        max_rows: Option<u64>,
        cache: Option<&str>,
        namespace: Option<NamespaceArg>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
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
    /// # query the table and iterate through the results one row at a time
    /// client.query_to_json_file(
    ///     path='/tmp/out.json',
    ///     query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
    ///     ref='my_ref_or_branch_name',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     path: The name or path of the file json to write the results to.
    ///     query: The Bauplan query to execute.
    ///     file_format: The format to write the results in; default: `json`. Allowed values are 'json' and 'jsonl'.
    ///     ref: The ref, branch name or tag name to query from.
    ///     max_rows: The maximum number of rows to return; default: `None` (no limit).
    ///     cache: Whether to enable or disable caching for the query.
    ///     namespace: The Namespace to run the query in. If not set, the query will be run in the default namespace for your account.
    ///     args: Additional arguments to pass to the query (default: None).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 600 seconds.
    /// Returns:
    ///     The path of the file written.
    #[pyo3(signature = (
        path: "str | pathlib.Path",
        query: "str",
        *,
        file_format: "Literal['json', 'jsonl']" = "json",
        r#ref: "str | Ref | None" = None,
        max_rows: "int | None" = None,
        cache: "Literal['on', 'off'] | None" = None,
        namespace: "str | Namespace | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
    ) -> "pathlib.Path")]
    #[allow(clippy::too_many_arguments)]
    fn query_to_json_file(
        &self,
        path: PathBuf,
        query: &str,
        file_format: &str,
        r#ref: Option<RefArg>,
        max_rows: Option<u64>,
        cache: Option<&str>,
        namespace: Option<NamespaceArg>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
    ) -> PyResult<PathBuf> {
        Err(PyNotImplementedError::new_err(
            "query_to_json_file is not implemented yet",
        ))
    }

    /// Execute a table scan (with optional filters) and return the results as an arrow Table.
    ///
    /// Note that this function uses SQLGlot to compose a safe SQL query,
    /// and then internally defer to the `query` function for the actual
    /// scan.
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// # run a table scan over the data lake
    /// # filters are passed as a string
    /// my_table = client.scan(
    ///     table='titanic',
    ///     ref='my_ref_or_branch_name',
    ///     namespace='bauplan',
    ///     columns=['Name'],
    ///     filters='Age < 30',
    /// )
    /// ```
    ///
    /// Parameters:
    ///     table: The table to scan.
    ///     ref: The ref, branch name or tag name to scan from.
    ///     columns: The columns to return (default: `None`).
    ///     filters: The filters to apply (default: `None`).
    ///     limit: The maximum number of rows to return (default: `None`).
    ///     cache: Whether to enable or disable caching for the query.
    ///     namespace: The Namespace to run the scan in. If not set, the scan will be run in the default namespace for your account.
    ///     args: dict of arbitrary args to pass to the backend.
    ///     priority: Optional job priority (1-10, where 10 is highest priority).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 600 seconds.
    /// Returns:
    ///     The scan results as a `pyarrow.Table`.
    #[pyo3(signature = (
        table: "str | Table",
        *,
        r#ref: "str | Ref | None" = None,
        columns: "list[str] | None" = None,
        filters: "str | None" = None,
        limit: "int | None" = None,
        cache: "Literal['on', 'off'] | None" = None,
        namespace: "str | Namespace | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
    ) -> "pyarrow.Table")]
    #[allow(clippy::too_many_arguments)]
    fn scan(
        &self,
        table: &str,
        r#ref: Option<RefArg>,
        columns: Option<Vec<String>>,
        filters: Option<&str>,
        limit: Option<usize>,
        cache: Option<&str>,
        namespace: Option<NamespaceArg>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "scan is not implemented yet",
        ))
    }
}
