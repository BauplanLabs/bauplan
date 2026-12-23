//! Run operations.

pub(crate) mod state;

use std::{collections::HashMap, path::PathBuf};

use pyo3::{exceptions::PyNotImplementedError, prelude::*};

use super::Client;
use super::job::{PyJobCheck, PyJobWithTasks};

#[pymethods]
#[expect(unused_variables)]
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
    ///     skip_expectations: Whether to exclude expectations from the plan.
    /// Returns:
    ///     A `bauplan.schema.JobCheck` with any errors, warnings and tips from the planner.
    ///
    /// Raises:
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot check the project.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (
        project_dir: "str",
        r#ref: "str",
        *,
        namespace: "str | None" = None,
        parameters: "dict[str, str | int | float | bool] | None" = None,
        skip_expectations: "bool" = false,
    ) -> "JobCheck")]
    fn check(
        &self,
        project_dir: PathBuf,
        r#ref: String,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        skip_expectations: bool,
    ) -> PyResult<PyJobCheck> {
        Err(PyNotImplementedError::new_err(
            "check is not implemented yet",
        ))
    }

    /// Run a Bauplan project and return the job and its tasks.
    ///
    /// ## Examples
    ///
    /// ```python
    /// #! client = bauplan.Client()
    /// job = client.run(
    ///     project_dir="./etl_pipelines/daily_sales",
    ///     ref="username.dev_branch",
    ///     namespace="sales_analytics",
    /// )
    /// print(job.status)
    /// ```
    ///
    /// Parameters:
    ///     project_dir: The directory containing `bauplan_project.yml` or `bauplan_project.yaml`.
    ///     ref: The ref, a branch, a tag or a commit hash.
    ///     namespace: The namespace to run the project in. Defaults to `bauplan`.
    ///     parameters: Parameters for SQL and Python models.
    ///     cache: Whether to reuse cached task outputs.
    ///     dry_run: Whether to run the project without materializing models.
    ///     skip_expectations: Whether to run the project without executing expectations.
    ///     preview: Whether to preview intermediate results.
    ///     detach: Whether to return immediately without waiting for the run to finish.
    ///     commit_message: Optional, the commit message. Without it, the server writes one for the operation.
    ///     expected_head: Optional, commit only if the branch points to this commit hash.
    ///     priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `5`.
    ///     timeout_seconds: How long the run may take, in seconds. Defaults to `3600`. Set to `None` for no deadline.
    /// Returns:
    ///     A `bauplan.schema.JobWithTasks` object.
    ///
    /// Raises:
    ///     `bauplan.exceptions.PlanningFailedError`: if planning fails.
    ///     `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
    ///     `bauplan.exceptions.BadRequestError`: if the request is invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot run the project.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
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
        detach: "bool" = false,
        commit_message: "str | None" = None,
        expected_head: "str | None" = None,
        priority: "int" = 5,
        timeout_seconds: "int | None" = 3600,
    ) -> "JobWithTasks")]
    #[allow(clippy::too_many_arguments)]
    fn run(
        &self,
        project_dir: PathBuf,
        r#ref: String,
        namespace: Option<String>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        dry_run: bool,
        skip_expectations: bool,
        preview: bool,
        detach: bool,
        commit_message: Option<String>,
        expected_head: Option<String>,
        priority: u8,
        timeout_seconds: Option<u32>,
    ) -> PyResult<Py<PyJobWithTasks>> {
        Err(PyNotImplementedError::new_err("run is not implemented yet"))
    }
}
