//! Run operations.

pub(crate) mod state;

use std::{collections::HashMap, path::PathBuf};

use pyo3::{exceptions::PyNotImplementedError, prelude::*};

use self::state::RunState;
use super::{Client, namespace::NamespaceArg, refs::RefArg};

#[pymethods]
#[expect(unused_variables)]
impl Client {
    /// Run a Bauplan project and return the state of the run. This is the equivalent of
    /// running through the CLI the `bauplan run` command.
    ///
    /// ## Examples
    ///
    /// ```python
    /// #! client = bauplan.Client()
    /// # Run a daily sales pipeline on a dev branch, and if successful and data is good, merge to main
    /// run_state = client.run(
    ///     project_dir='./etl_pipelines/daily_sales',
    ///     ref="username.dev_branch",
    ///     namespace='sales_analytics',
    /// )
    ///
    /// if str(run_state.job_status).lower() != "success":
    ///     raise RuntimeError(f"{run_state.job_id} failed: {run_state.job_status} - {run_state.error}")
    /// ```
    ///
    /// Parameters:
    ///     project_dir: The directory of the project (where the `bauplan_project.yml` or `bauplan_project.yaml` file is located).
    ///     ref: The ref, branch name or tag name from which to run the project.
    ///     namespace: The Namespace to run the job in. If not set, the job will be run in the default namespace.
    ///     parameters: Parameters for templating into SQL or Python models.
    ///     cache: Whether to enable caching for the run. Defaults to True. Set to False to disable caching.
    ///     transaction: Whether to enable transaction mode for the run. Defaults to True. Set to False to disable transaction mode.
    ///     dry_run: Whether to enable or disable dry-run mode for the run; models are not materialized.
    ///     strict: Whether failing expectations fail the run. Defaults to True. Set to False to disable strict mode.
    ///     preview: Whether to enable or disable preview mode for the run.
    ///     args: Additional arguments (optional).
    ///     priority: Optional job priority (1-10, where 10 is highest priority).
    ///     client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 3600 seconds.
    ///     detach: Whether to detach the run and return immediately instead of blocking on log streaming.
    /// Returns:
    ///     `bauplan.state.RunState`: The state of the run.
    #[pyo3(signature = (
        project_dir: "str",
        *,
        r#ref: "str | Ref | None" = None,
        namespace: "str | Namespace | None" = None,
        parameters: "dict[str, str | int | float | bool | None] | None" = None,
        cache: "bool" = true,
        transaction: "bool" = true,
        dry_run: "bool | None" = None,
        strict: "bool" = true,
        preview: "str | None" = None,
        args: "dict[str, str] | None" = None,
        priority: "int | None" = None,
        client_timeout: "int | None" = None,
        detach: "bool" = false,
    ) -> "RunState")]
    #[allow(clippy::too_many_arguments)]
    fn run(
        &self,
        project_dir: PathBuf,
        r#ref: Option<RefArg>,
        namespace: Option<NamespaceArg>,
        parameters: Option<HashMap<String, Py<PyAny>>>,
        cache: bool,
        transaction: bool,
        dry_run: Option<bool>,
        strict: bool,
        preview: Option<&str>,
        args: Option<HashMap<String, String>>,
        priority: Option<u32>,
        client_timeout: Option<u64>,
        detach: bool,
    ) -> PyResult<RunState> {
        Err(PyNotImplementedError::new_err("run is not implemented yet"))
    }
}
