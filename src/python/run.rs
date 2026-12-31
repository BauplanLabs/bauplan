//! Run operations.

pub(crate) mod state;

use std::{collections::BTreeMap, path::PathBuf};

use bauplan_api::job::{JobRequest, ParameterValue, RunSpec};
use bauplan_api::model::{CatalogContext, CommitOptions};
use pyo3::{
    exceptions::{PyTypeError, PyValueError},
    prelude::*,
    types::{IntoPyDict, PyBool, PyFloat, PyInt, PyString},
};

use super::Client;
use super::exceptions::{BauplanError, api_error};
use super::job::{PyJobCheck, PyJobWithTasks, check_interrupt, completed_job};
use crate::project::ProjectFile;
use crate::run::{self, LogLine};

fn parameter_values(
    py: Python<'_>,
    parameters: Option<BTreeMap<String, Py<PyAny>>>,
) -> PyResult<BTreeMap<String, ParameterValue>> {
    let mut values = BTreeMap::new();
    for (name, value) in parameters.unwrap_or_default() {
        let value = value.bind(py);
        let value = if value.is_instance_of::<PyBool>() {
            ParameterValue::Bool(value.extract()?)
        } else if value.is_instance_of::<PyInt>() {
            ParameterValue::Int(value.extract()?)
        } else if value.is_instance_of::<PyFloat>() {
            ParameterValue::Float(value.extract()?)
        } else if value.is_instance_of::<PyString>() {
            ParameterValue::String(value.extract()?)
        } else {
            return Err(PyTypeError::new_err(format!(
                "expected str, int, float or bool for parameter {name:?}"
            )));
        };
        values.insert(name, value);
    }
    Ok(values)
}

fn project_error(err: impl Into<anyhow::Error>) -> PyErr {
    BauplanError::new_err(format!("{:#}", err.into()))
}

fn write_log(
    py: Python<'_>,
    logger: Option<&Py<PyAny>>,
    id: &str,
    line: LogLine<'_>,
) -> PyResult<()> {
    let (stream, text) = match line {
        LogLine::Stdout(s) => ("stdout", s),
        LogLine::Stderr(s) => ("stderr", s),
    };
    if let Some(logger) = logger {
        let extra = [("task_id", id), ("stream", stream)].into_py_dict(py)?;
        let kwargs = [("extra", extra)].into_py_dict(py)?;
        let text = text.trim_end_matches(['\r', '\n']);
        logger.call_method(py, "info", (text,), Some(&kwargs))?;
    } else {
        let out = py.import("sys")?.getattr(stream)?;
        out.call_method1("write", (text,))?;
        out.call_method0("flush")?;
    }
    Ok(())
}

#[pymethods]
impl Client {
    /// Check a project for errors and warnings without running it.
    ///
    /// ```python
    /// #! client = bauplan.Client()
    /// result = client.check("./etl_pipelines/daily_sales", ref="username.dev_branch")
    /// print(result.diagnostics)
    /// ```
    ///
    /// Parameters:
    ///     project_dir: The directory containing `bauplan_project.yml` or `bauplan_project.yaml`.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     namespace: The namespace for unqualified table names. Defaults to `bauplan`.
    ///     parameters: Parameters for SQL and Python models.
    /// Returns:
    ///     A `bauplan.schema.JobCheck` with any errors, warnings and tips from the planner.
    ///
    /// Raises:
    ///     `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot check the project.
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when we can't read the project, create its snapshot or communicate with the server.
    #[pyo3(signature = (
        project_dir: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
    ) -> "JobCheck")]
    fn check(
        &self,
        py: Python<'_>,
        project_dir: PathBuf,
        r#ref: String,
        namespace: Option<String>,
        parameters: Option<BTreeMap<String, Py<PyAny>>>,
    ) -> PyResult<PyJobCheck> {
        let context = CatalogContext {
            catalog: self.profile.catalog.clone(),
            r#ref,
            namespace,
        };
        let request = run::check_request(context, parameter_values(py, parameters)?);
        py.detach(|| {
            let project = ProjectFile::from_dir(project_dir).map_err(project_error)?;
            let (boundary, parts) = run::body(&project, request).map_err(project_error)?;
            Python::attach(|py| py.check_signals())?;
            let check = self.jobs().check_run_job(&boundary, parts);
            Python::attach(|py| py.check_signals())?;
            Ok(check.map_err(api_error)?.into())
        })
    }

    /// Run a Bauplan project and return the job and its tasks.
    ///
    /// With `detach=True` (the default), this returns as soon as the server accepts
    /// the run. Use `Client.wait_for_job` to wait without streaming logs.
    ///
    /// With `detach=False`, the client waits for the run and streams task output
    /// to `sys.stdout` and `sys.stderr`. If a stream is unavailable, the client
    /// still waits for the job. Ctrl-C asks the server to cancel the run.
    /// Both `JobFailedError` and `JobCancelledError` include the job in `exc.job`.
    ///
    /// ## Examples
    ///
    /// ```python
    /// #! client = bauplan.Client()
    /// job = client.run(
    ///     project_dir="./etl_pipelines/daily_sales",
    ///     ref="username.dev_branch",
    ///     namespace="sales_analytics",
    ///     detach=False,
    /// )
    /// print(job.status)
    /// ```
    ///
    /// Parameters:
    ///     project_dir: The directory containing `bauplan_project.yml` or `bauplan_project.yaml`.
    ///     ref: The branch to run the project on.
    ///     namespace: The namespace to run the project in. Defaults to `bauplan`.
    ///     parameters: Parameters for SQL and Python models.
    ///     cache: Whether to reuse cached task outputs.
    ///     dry_run: Whether to run the project without materializing models.
    ///     skip_expectations: Whether to run the project without executing expectations.
    ///     preview: Whether to include a preview of intermediate results in the task logs. Use `detach=False` to see it live.
    ///     detach: Whether to return immediately after submission. Defaults to `True`.
    ///     logger: With `detach=False`, send both stdout and stderr to `logger.info`
    ///         instead of `sys.stdout` and `sys.stderr`. Each record includes
    ///         `task_id` and `stream` (`stdout` or `stderr`).
    ///     commit_message: Optional, the commit message. Without it, the server writes one for the operation.
    ///     expected_head: Optional, require this commit hash at submission and when merging the run.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `5`.
    ///     timeout_seconds: How long the run may take, in seconds. Defaults to `3600`. Set to `None` for no deadline.
    /// Returns:
    ///     A `bauplan.schema.JobWithTasks` object.
    ///
    /// Raises:
    ///     `ValueError`: if `logger` is set with `detach=True`.
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.JobFailedError`: if the run fails with `detach=False`.
    ///     `bauplan.exceptions.JobCancelledError`: if the run is cancelled with `detach=False`.
    ///     `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
    ///     `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
    ///     `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head` at submission.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot run the project.
    ///     `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of the Bauplan exceptions above, also raised when we can't read the project, create its snapshot or communicate with the server.
    #[pyo3(signature = (
        project_dir: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
        cache: "bool" = true,
        dry_run: "bool" = false,
        skip_expectations: "bool" = false,
        preview: "bool" = false,
        detach: "bool" = true,
        logger: "logging.Logger | None" = None,
        commit_message: "str | None" = None,
        expected_head: "str | None" = None,
        priority: "int" = 5,
        timeout_seconds: "int | None" = 3600,
    ) -> "JobWithTasks")]
    #[allow(clippy::too_many_arguments)]
    fn run(
        &self,
        py: Python<'_>,
        project_dir: PathBuf,
        r#ref: String,
        namespace: Option<String>,
        parameters: Option<BTreeMap<String, Py<PyAny>>>,
        cache: bool,
        dry_run: bool,
        skip_expectations: bool,
        preview: bool,
        detach: bool,
        logger: Option<Py<PyAny>>,
        commit_message: Option<String>,
        expected_head: Option<String>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<Py<PyJobWithTasks>> {
        if let Some(logger) = &logger {
            if detach {
                return Err(PyValueError::new_err("logger requires detach=False"));
            }
            if !logger
                .bind(py)
                .is_instance(&py.import("logging")?.getattr("Logger")?)?
            {
                return Err(PyTypeError::new_err("logger must be a logging.Logger"));
            }
        }
        let request = JobRequest {
            spec: RunSpec {
                context: CatalogContext {
                    catalog: self.profile.catalog.clone(),
                    r#ref,
                    namespace,
                },
                parameters: parameter_values(py, parameters)?,
                cache,
                dry_run,
                skip_expectations,
                preview,
                live: !detach,
                commit: CommitOptions {
                    message: commit_message,
                    expected_head,
                },
            },
            priority,
            timeout_seconds,
        };
        let job = py.detach(|| {
            let project = ProjectFile::from_dir(project_dir).map_err(project_error)?;
            let (boundary, parts) = run::body(&project, request).map_err(project_error)?;
            let client = self.jobs();
            Python::attach(|py| py.check_signals())?;
            let mut job = match client.create_run_job(&boundary, parts) {
                Ok(job) => job,
                Err(err) => {
                    check_interrupt(&client, None)?;
                    return Err(api_error(err));
                }
            };
            if detach {
                check_interrupt(&client, Some(&job.job))?;
                return Ok(job);
            }
            let result = run::poll(
                &client,
                &mut job,
                |job| {
                    check_interrupt(&client, Some(&job.job))?;
                    Ok(())
                },
                move |id, line| {
                    Python::attach(|py| write_log(py, logger.as_ref(), id, line))?;
                    Ok(())
                },
            );
            completed_job(job, result)
        })?;
        PyJobWithTasks::new(py, job)
    }
}
