//! Job operations.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use pyo3::{exceptions::PyNotImplementedError, prelude::*};
use serde::Serialize;

use super::{Client, paginate::PyPaginator};

/// The execution state of a job.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[pyclass(
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    from_py_object,
    eq,
    str
)]
pub(crate) enum JobState {
    #[default]
    Unspecified,
    NotStarted,
    Running,
    Complete,
    Abort,
    Fail,
    Other,
}

impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobState::Unspecified => write!(f, "Unspecified"),
            JobState::NotStarted => write!(f, "Not Started"),
            JobState::Running => write!(f, "Running"),
            JobState::Complete => write!(f, "Complete"),
            JobState::Abort => write!(f, "Abort"),
            JobState::Fail => write!(f, "Fail"),
            JobState::Other => write!(f, "Other"),
        }
    }
}

/// The kind of a job.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[pyclass(
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    from_py_object,
    eq,
    str
)]
pub(crate) enum JobKind {
    #[default]
    Unspecified,
    Run,
    Query,
    ImportPlanCreate,
    ImportPlanApply,
    TablePlanCreate,
    TablePlanCreateApply,
    TableImport,
    ExternalTableCreate,
}

impl std::fmt::Display for JobKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobKind::Unspecified => write!(f, "Unknown"),
            JobKind::Run => write!(f, "Run"),
            JobKind::Query => write!(f, "Query"),
            JobKind::ImportPlanCreate => write!(f, "ImportPlanCreate"),
            JobKind::ImportPlanApply => write!(f, "ImportPlanApply"),
            JobKind::TablePlanCreate => write!(f, "TablePlanCreate"),
            JobKind::TablePlanCreateApply => write!(f, "TablePlanCreateApply"),
            JobKind::TableImport => write!(f, "TableImport"),
            JobKind::ExternalTableCreate => write!(f, "ExternalTableCreate"),
        }
    }
}

/// The record of running a pipeline, query, or an import (see `bauplan.schema.JobKind` for all job kinds).
#[derive(Debug, Clone, Serialize)]
#[pyclass(module = "bauplan.schema", from_py_object, get_all)]
pub(crate) struct Job {
    /// The unique identifier for this job.
    id: String,
    /// The job's current state.
    status: JobState,
    /// A human-readable status string (e.g. "running", "complete").
    human_readable_status: String,
    /// The type of job (query, run, import, etc.).
    kind: JobKind,
    /// The user who submitted the job.
    user: String,
    /// When the job was created.
    created_at: Option<DateTime<Utc>>,
    /// When the job started executing.
    started_at: Option<DateTime<Utc>>,
    /// When the job finished (successfully or not).
    finished_at: Option<DateTime<Utc>>,
    /// The runner instance assigned to execute this job.
    runner: String,
    /// Error message for failed jobs, when available.
    error_message: Option<String>,
}

#[pymethods]
impl Job {
    fn __repr__(&self) -> String {
        format!(
            "Job(id={:?}, kind={:?}, status={}, user={:?})",
            self.id, self.kind, self.status, self.user,
        )
    }
}

/// The output stream of a log event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[pyclass(name = "JobLogStream", module = "bauplan.schema", from_py_object, eq)]
pub(crate) enum JobLogStream {
    #[pyo3(name = "STDOUT")]
    Stdout,
    #[pyo3(name = "STDERR")]
    Stderr,
}

/// The severity level of a log event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[pyclass(name = "JobLogLevel", module = "bauplan.schema", eq)]
pub(crate) enum JobLogLevel {
    #[pyo3(name = "ERROR")]
    Error,
    #[pyo3(name = "WARN")]
    Warn,
    #[pyo3(name = "DEBUG")]
    Debug,
    #[pyo3(name = "INFO")]
    Info,
    #[pyo3(name = "TRACE")]
    Trace,
}

/// A single log message from a job execution. When you output logs within a Python model, they are persisted as `JobLogEvent`s.
#[derive(Debug, Clone, Serialize)]
#[pyclass(name = "JobLogEvent", module = "bauplan.schema", get_all)]
pub(crate) struct JobLogEvent {
    /// The output stream (STDOUT, STDERR).
    pub stream: JobLogStream,
    /// The log level (ERROR, WARN, DEBUG, INFO, TRACE).
    pub level: JobLogLevel,
    /// The log message.
    pub message: String,
}

#[pymethods]
impl JobLogEvent {
    fn __repr__(&self) -> String {
        format!(
            "JobLogEvent(level={:?}, message={:?})",
            self.level, self.message
        )
    }
}

/// A node in the job DAG (a model).
#[derive(Debug, Clone, Serialize)]
#[pyclass(module = "bauplan.schema", get_all)]
pub(crate) struct DAGNode {
    /// The unique identifier for this node (model).
    id: String,
    /// The model name.
    name: String,
}

/// A dependency between two `DAGNode` instances, representing dataflow.
#[derive(Debug, Clone, Serialize)]
#[pyclass(module = "bauplan.schema", get_all)]
pub(crate) struct DAGEdge {
    /// The source model ID. `None` when the data source is a table scan rather than another model's output.
    source_model: Option<String>,
    /// The destination model ID.
    destination_model: String,
}

/// The working context of a job, including its ref, DAG, code snapshot, and logs.
#[derive(Debug, Clone)]
#[pyclass(module = "bauplan.schema", get_all)]
pub(crate) struct JobContext {
    pub id: String,
    pub project_id: Option<String>,
    pub project_name: Option<String>,
    pub r#ref: Option<String>,
    pub tx_ref: Option<String>,
    pub logs: Vec<JobLogEvent>,
    pub dag_nodes: Vec<DAGNode>,
    pub dag_edges: Vec<DAGEdge>,
    pub snapshot_dict: HashMap<String, String>,
    pub error_message: Option<String>,
    pub sql_query: Option<String>,
}

#[pymethods]
#[expect(unused_variables)]
impl Client {
    /// EXPERIMENTAL: Get a job by ID.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// job = client.get_job(my_job.id)
    /// print(f"{job.human_readable_status} ({job.kind})")
    /// ```
    ///
    /// Parameters:
    ///     job_id: A job ID
    /// Returns:
    ///     A `bauplan.schema.Job` object.
    #[pyo3(signature = (job_id, /) -> "Job")]
    fn get_job(&self, job_id: &str) -> PyResult<Job> {
        Err(PyNotImplementedError::new_err(
            "get_job is not implemented yet",
        ))
    }

    /// Get jobs with optional filtering.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// for job in client.get_jobs():
    ///     print(f"{job.id}: {job.status} ({job.kind})")
    /// ```
    ///
    /// Parameters:
    ///     filter_by_current_user: Optional[bool]: If True (the default), only return jobs
    ///         belonging to the current user. Mutually exclusive with filter_by_users.
    ///     filter_by_ids: Optional[Union[str, List[str]]]: Optional, filter by job IDs.
    ///     filter_by_users: Optional[Union[str, List[str]]]: Optional, filter by job users.
    ///     filter_by_kinds: Optional[Union[str, JobKind, List[Union[str, JobKind]]]]: Optional, filter by job kinds.
    ///     filter_by_statuses: Optional[Union[str, JobState, List[Union[str, JobState]]]]: Optional, filter by job statuses.
    ///     filter_by_created_after: Optional[datetime]: Optional, filter jobs created after this datetime.
    ///     filter_by_created_before: Optional[datetime]: Optional, filter jobs created before this datetime.
    ///     limit: Optional[int]: Optional, max number of jobs to return.
    ///
    /// Returns:
    ///     An iterator over `bauplan.schema.Job` objects.
    #[pyo3(signature = (
        *,
        filter_by_current_user=true,
        filter_by_ids: "str | list[str] | list[Job] | None" = None,
        filter_by_users: "str | list[str] | None" = None,
        filter_by_kinds: "str | JobKind | list[str] | list[JobKind] | None" = None,
        filter_by_statuses: "str | JobState | list[str] | list[JobState] | None" = None,
        filter_by_created_after=None,
        filter_by_created_before=None,
        limit=None,
    ) -> "typing.Iterator[Job]")]
    #[allow(clippy::too_many_arguments)]
    fn get_jobs(
        &self,
        filter_by_current_user: bool,
        filter_by_ids: Option<Py<PyAny>>,
        filter_by_users: Option<Py<PyAny>>,
        filter_by_kinds: Option<Py<PyAny>>,
        filter_by_statuses: Option<Py<PyAny>>,
        filter_by_created_after: Option<DateTime<Utc>>,
        filter_by_created_before: Option<DateTime<Utc>>,
        limit: Option<usize>,
    ) -> PyResult<PyPaginator> {
        Err(PyNotImplementedError::new_err(
            "get_jobs is not implemented yet",
        ))
    }

    /// EXPERIMENTAL: Get logs for a job.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// for log in client.get_job_logs(my_job.id):
    ///     print(f"[{log.level}] {log.message}")
    /// ```
    ///
    /// Parameters:
    ///     job: Union[str, Job]: A job ID or a Job instance.
    /// Returns:
    ///     A list of `bauplan.schema.JobLogEvent` objects representing the log events for the job.
    #[pyo3(signature = (job: "str | Job") -> "list[JobLogEvent]")]
    fn get_job_logs(&self, job: Py<PyAny>) -> PyResult<Vec<JobLogEvent>> {
        Err(PyNotImplementedError::new_err(
            "get_job_logs is not implemented yet",
        ))
    }

    /// EXPERIMENTAL: Get context for a job by ID.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// ctx = client.get_job_context(my_job.id, include_logs=True)
    /// print(f"ref: {ctx.ref}, project: {ctx.project_name}")
    /// for log in ctx.logs:
    ///     print(f"[{log.level}] {log.message}")
    /// ```
    ///
    /// Parameters:
    ///     job: Union[str, Job]: A job ID or a Job instance.
    ///     include_logs: bool: Whether to include logs in the response.
    ///     include_snapshot: bool: Whether to include the code snapshot in the response.
    /// Returns:
    ///     A `bauplan.schema.JobContext` object containing the job details, and optionally logs and snapshot.
    #[pyo3(signature = (job: "str | Job", *, include_logs=false, include_snapshot=false) -> "JobContext")]
    fn get_job_context(
        &self,
        job: Py<PyAny>,
        include_logs: bool,
        include_snapshot: bool,
    ) -> PyResult<JobContext> {
        Err(PyNotImplementedError::new_err(
            "get_job_context is not implemented yet",
        ))
    }

    /// EXPERIMENTAL: Get context for multiple jobs.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// contexts = client.get_job_contexts([my_job], include_logs=True)
    /// for ctx in contexts:
    ///     print(f"{ctx.id}: {ctx.project_name} on {ctx.ref}")
    /// ```
    ///
    /// Parameters:
    ///     jobs: list[Union[str, Job]]: A list of job IDs or Job instances.
    ///     include_logs: bool: Whether to include logs in the response.
    ///     include_snapshot: bool: Whether to include the code snapshot in the response.
    /// Returns:
    ///     A list of `bauplan.schema.JobContext` objects containing the job details, and optionally logs and snapshot.
    #[pyo3(signature = (jobs: "str | list[str] | list[Job]", *, include_logs=false, include_snapshot=false) -> "list[JobContext]")]
    fn get_job_contexts(
        &self,
        jobs: Py<PyAny>,
        include_logs: bool,
        include_snapshot: bool,
    ) -> PyResult<Vec<JobContext>> {
        Err(PyNotImplementedError::new_err(
            "get_job_contexts is not implemented yet",
        ))
    }

    /// EXPERIMENTAL: Cancel a job by ID.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// # Kick off a pipeline without blocking, then cancel it if it's taking too long
    /// state = client.run(
    ///     project_dir='./my_pipeline',
    ///     ref='username.dev_branch',
    ///     detach=True,
    /// )
    /// if state.job_id:
    ///     client.cancel_job(state.job_id)
    /// ```
    ///
    /// Parameters:
    ///     job_id: A job ID
    #[pyo3(signature = (job_id, /) -> "None")]
    fn cancel_job(&self, job_id: &str) -> PyResult<()> {
        Err(PyNotImplementedError::new_err(
            "cancel_job is not implemented yet",
        ))
    }
}
