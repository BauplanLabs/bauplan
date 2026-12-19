//! Job operations.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context as _;
use arrow_schema::Schema;
use bauplan_api::arrow_schema::ArrowSchema;
use bauplan_api::diagnostic::{Diagnostic, Severity, SourceRef};
use bauplan_api::gropius::client::ClientError;
use bauplan_api::job::{
    self, JobApiClient, JobDetails, JobFailure, JobFilters, JobStatus, ParameterValue, TaskFailure,
    TaskKind, TaskStatus,
};
use bauplan_api::model::CommitRef;
use bauplan_api::pagination::ListQuery;
use chrono::{DateTime, Utc};
use pyo3::{
    IntoPyObjectExt,
    exceptions::{PyKeyboardInterrupt, PyTimeoutError},
    prelude::*,
    types::PyDict,
};

use super::Client;
use super::exceptions::{
    BauplanError, BauplanJobError, BauplanStatusError, JobCancelledError, JobFailedError,
    api_error, api_error_ref,
};
use super::paginate::PyPaginator;

pub(super) fn check_interrupt(client: &JobApiClient, job: Option<&job::Job>) -> PyResult<()> {
    Python::attach(|py| py.check_signals()).inspect_err(|err| {
        if Python::attach(|py| err.is_instance_of::<PyKeyboardInterrupt>(py)) {
            match job {
                Some(job) => crate::job::cancel(client, job),
                None => tracing::warn!("No job ID received. The job may still be running."),
            }
        }
    })
}

// Keep the original exception type for HTTP, timeout and filesystem errors.
pub(super) fn with_job(exception: PyErr, job: job::JobWithTasks) -> PyErr {
    Python::attach(|py| {
        if let Ok(job) = PyJobWithTasks::new(py, job) {
            let _ = exception.value(py).setattr("job", job);
        }
    });
    exception
}

fn wait_error(err: anyhow::Error, job: Option<job::JobWithTasks>) -> PyErr {
    if let Some(api) = err.downcast_ref::<ClientError<job::GetJobError>>() {
        let exception = api_error_ref(api);
        let _ = Python::attach(|py| exception.add_note(py, err.to_string()));
        return match job {
            Some(job) => with_job(exception, job),
            None => exception,
        };
    }
    err.downcast::<PyErr>()
        .unwrap_or_else(BauplanError::new_err)
}

pub(super) fn completed_job(
    job: job::JobWithTasks,
    result: anyhow::Result<()>,
) -> PyResult<job::JobWithTasks> {
    if let Err(err) = result {
        return Err(wait_error(err, Some(job)));
    }

    let into_python = |job| Python::attach(|py| PyJobWithTasks::new(py, job));
    let id = &job.job.id;
    let err = match &job.job.status {
        JobStatus::Completed => return Ok(job),
        JobStatus::Failed(reason) => {
            let message = crate::diagnostic::failure_message(&job, reason);
            PyErr::new::<JobFailedError, _>((message, into_python(job)?))
        }
        JobStatus::Cancelled => PyErr::new::<JobCancelledError, _>((
            format!("job {id} was cancelled"),
            into_python(job)?,
        )),
        JobStatus::Running | JobStatus::Unknown(_) => PyErr::new::<BauplanJobError, _>((
            format!("could not confirm whether job {id} succeeded"),
            into_python(job)?,
        )),
    };
    Err(err)
}

/// The execution status of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(
    name = "JobStatus",
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    frozen,
    eq,
    hash
)]
pub(crate) enum PyJobStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
    Unknown,
}

/// Why a job failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(
    name = "JobFailure",
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    frozen,
    eq,
    hash
)]
pub(crate) enum PyJobFailure {
    Planning,
    Task,
    Internal,
    MergeConflict,
    BranchHeadChanged,
    Unknown,
}

/// The kind of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(
    name = "JobKind",
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    frozen,
    eq,
    hash
)]
pub(crate) enum PyJobKind {
    Run,
    Query,
    Unknown,
}

/// A location in a source file.
#[derive(Clone)]
#[pyclass(name = "SourceRef", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PySourceRef {
    filepath: PathBuf,
    /// Start and end byte offsets, excluding the end.
    span: (usize, usize),
    label: String,
}

impl From<SourceRef> for PySourceRef {
    fn from(source: SourceRef) -> Self {
        Self {
            filepath: source.filepath,
            span: (source.span.start, source.span.end),
            label: source.label,
        }
    }
}

/// An error, warning or tip about the submitted code.
#[derive(Clone)]
#[pyclass(name = "Diagnostic", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyDiagnostic {
    kind: &'static str,
    message: String,
    source: Vec<PySourceRef>,
    help: Option<String>,
}

#[pymethods]
impl PyDiagnostic {
    fn __repr__(&self) -> String {
        format!(
            "Diagnostic(kind={:?}, message={:?})",
            self.kind, self.message
        )
    }
}

impl From<Diagnostic> for PyDiagnostic {
    fn from(diagnostic: Diagnostic) -> Self {
        Self {
            kind: match diagnostic.kind {
                Severity::Error => "error",
                Severity::Warning => "warning",
                Severity::Tip => "tip",
            },
            message: diagnostic.message,
            source: diagnostic.source.into_iter().map(Into::into).collect(),
            help: diagnostic.help,
        }
    }
}

/// The result of checking a project without creating a job.
#[pyclass(name = "JobCheck", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyJobCheck {
    /// Whether the planner could plan the project.
    success: bool,
    /// Errors, warnings and tips from the planner.
    diagnostics: Vec<PyDiagnostic>,
}

#[pymethods]
impl PyJobCheck {
    fn __repr__(&self) -> String {
        let diagnostics: Vec<String> = self
            .diagnostics
            .iter()
            .map(PyDiagnostic::__repr__)
            .collect();
        format!(
            "JobCheck(success={}, diagnostics=[{}])",
            if self.success { "True" } else { "False" },
            diagnostics.join(", ")
        )
    }
}

impl From<job::JobCheck> for PyJobCheck {
    fn from(check: job::JobCheck) -> Self {
        Self {
            success: check.success,
            diagnostics: check.diagnostics.into_iter().map(Into::into).collect(),
        }
    }
}

/// A commit in a catalog.
#[derive(Clone, PartialEq, Eq, Hash)]
#[pyclass(
    name = "CommitRef",
    module = "bauplan.schema",
    frozen,
    get_all,
    eq,
    hash
)]
pub(crate) struct PyCommitRef {
    catalog: String,
    commit_hash: String,
}

#[pymethods]
impl PyCommitRef {
    fn __repr__(&self) -> String {
        format!(
            "CommitRef(catalog={:?}, commit_hash={:?})",
            self.catalog, self.commit_hash
        )
    }
}

impl From<CommitRef> for PyCommitRef {
    fn from(commit: CommitRef) -> Self {
        Self {
            catalog: commit.catalog,
            commit_hash: commit.commit_hash,
        }
    }
}

fn parameters<'py>(
    py: Python<'py>,
    values: &BTreeMap<String, ParameterValue>,
) -> PyResult<Bound<'py, PyDict>> {
    let params = PyDict::new(py);
    for (name, value) in values {
        match value {
            ParameterValue::Bool(v) => params.set_item(name, v)?,
            ParameterValue::Int(v) => params.set_item(name, v)?,
            ParameterValue::Float(v) => params.set_item(name, v)?,
            ParameterValue::String(v) => params.set_item(name, v)?,
            ParameterValue::Unknown(_) => {
                let json = serde_json::to_string(value).map_err(BauplanError::new_err)?;
                params.set_item(name, py.import("json")?.call_method1("loads", (json,))?)?;
            }
        }
    }
    Ok(params)
}

/// A pipeline run and the commits it reads and writes.
#[derive(Clone)]
#[pyclass(name = "RunDetails", module = "bauplan.schema", frozen)]
pub(crate) struct PyRunDetails {
    #[pyo3(get)]
    snapshot_id: String,
    #[pyo3(get)]
    catalog: String,
    #[pyo3(get)]
    r#ref: String,
    #[pyo3(get)]
    namespace: Option<String>,
    /// The commit resolved at planning time, if known.
    #[pyo3(get)]
    base_commit: Option<PyCommitRef>,
    parameters: BTreeMap<String, ParameterValue>,
    #[pyo3(get)]
    cache: bool,
    #[pyo3(get)]
    dry_run: bool,
    #[pyo3(get)]
    skip_expectations: bool,
    #[pyo3(get)]
    preview: bool,
    #[pyo3(get)]
    live: bool,
    #[pyo3(get)]
    commit_message: Option<String>,
    #[pyo3(get)]
    expected_head: Option<String>,
    #[pyo3(get)]
    transaction_branch: Option<String>,
    /// The commit produced by the run, if any.
    #[pyo3(get)]
    commit: Option<PyCommitRef>,
}

#[pymethods]
impl PyRunDetails {
    fn __repr__(&self) -> String {
        format!(
            "RunDetails(snapshot_id={:?}, ref={:?})",
            self.snapshot_id, self.r#ref
        )
    }

    #[getter]
    fn parameters<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        parameters(py, &self.parameters)
    }
}

impl From<job::RunDetails> for PyRunDetails {
    fn from(run: job::RunDetails) -> Self {
        let spec = run.spec;
        Self {
            snapshot_id: run.snapshot_id,
            catalog: spec.context.catalog,
            r#ref: spec.context.r#ref,
            namespace: spec.context.namespace,
            base_commit: run.base_commit.map(Into::into),
            parameters: spec.parameters,
            cache: spec.cache,
            dry_run: spec.dry_run,
            skip_expectations: spec.skip_expectations,
            preview: spec.preview,
            live: spec.live,
            commit_message: spec.commit.message,
            expected_head: spec.commit.expected_head,
            transaction_branch: run.transaction_branch,
            commit: run.commit.map(Into::into),
        }
    }
}

/// A SQL query and the commit it reads from.
#[derive(Clone)]
#[pyclass(name = "QueryDetails", module = "bauplan.schema", frozen)]
pub(crate) struct PyQueryDetails {
    #[pyo3(get)]
    sql: String,
    #[pyo3(get)]
    catalog: String,
    #[pyo3(get)]
    r#ref: String,
    #[pyo3(get)]
    namespace: Option<String>,
    /// The commit resolved at planning time, if known.
    #[pyo3(get)]
    base_commit: Option<PyCommitRef>,
    #[pyo3(get)]
    cache: bool,
}

#[pymethods]
impl PyQueryDetails {
    fn __repr__(&self) -> String {
        format!(
            "QueryDetails(ref={:?}, cache={})",
            self.r#ref,
            if self.cache { "True" } else { "False" }
        )
    }
}

impl From<job::QueryDetails> for PyQueryDetails {
    fn from(query: job::QueryDetails) -> Self {
        let spec = query.spec;
        Self {
            sql: spec.sql,
            catalog: spec.context.catalog,
            r#ref: spec.context.r#ref,
            namespace: spec.context.namespace,
            base_commit: query.base_commit.map(Into::into),
            cache: spec.cache,
        }
    }
}

/// A pipeline run or a SQL query.
#[pyclass(name = "Job", module = "bauplan.schema", frozen, subclass, get_all)]
pub(crate) struct PyJob {
    /// The job ID.
    id: String,
    /// The kind of job.
    kind: PyJobKind,
    /// The run details, or `None` for other jobs.
    run: Option<PyRunDetails>,
    /// The query details, or `None` for other jobs.
    query: Option<PyQueryDetails>,
    /// The current status of the job.
    status: PyJobStatus,
    /// Why the job failed, or `None` if its status is not `FAILED`.
    failure: Option<PyJobFailure>,
    /// The ID of a failed task if `failure` is `JobFailure.TASK`, otherwise `None`.
    failed_task_id: Option<String>,
    /// Diagnostics from the planner.
    diagnostics: Vec<PyDiagnostic>,
    /// The priority of the job, from 1 to 10, where 10 is the highest.
    priority: u8,
    /// When the job was created.
    created_at: DateTime<Utc>,
    /// When the job must stop, if a deadline was set.
    deadline: Option<DateTime<Utc>>,
    /// When the job finished.
    finished_at: Option<DateTime<Utc>>,
}

impl From<job::Job> for PyJob {
    fn from(job: job::Job) -> Self {
        let (kind, run, query) = match job.details {
            JobDetails::Run(run) => (PyJobKind::Run, Some(run.into()), None),
            JobDetails::Query(query) => (PyJobKind::Query, None, Some(query.into())),
            JobDetails::Unknown(_) => (PyJobKind::Unknown, None, None),
        };
        let (status, failure) = match job.status {
            JobStatus::Running => (PyJobStatus::Running, None),
            JobStatus::Completed => (PyJobStatus::Completed, None),
            JobStatus::Failed(failure) => (PyJobStatus::Failed, Some(failure)),
            JobStatus::Cancelled => (PyJobStatus::Cancelled, None),
            JobStatus::Unknown(_) => (PyJobStatus::Unknown, None),
        };
        let (failure, failed_task_id) = match failure {
            Some(JobFailure::Planning) => (Some(PyJobFailure::Planning), None),
            Some(JobFailure::Task { task_id }) => (Some(PyJobFailure::Task), Some(task_id)),
            Some(JobFailure::Internal) => (Some(PyJobFailure::Internal), None),
            Some(JobFailure::MergeConflict) => (Some(PyJobFailure::MergeConflict), None),
            Some(JobFailure::BranchHeadChanged) => (Some(PyJobFailure::BranchHeadChanged), None),
            Some(JobFailure::Unknown(_)) => (Some(PyJobFailure::Unknown), None),
            None => (None, None),
        };

        Self {
            id: job.id,
            kind,
            run,
            query,
            status,
            failure,
            failed_task_id,
            diagnostics: job.diagnostics.into_iter().map(Into::into).collect(),
            priority: job.priority,
            created_at: job.created_at,
            deadline: job.deadline,
            finished_at: job.finished_at,
        }
    }
}

#[pymethods]
impl PyJob {
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(format!(
            "Job(id={:?}, kind={}, status={})",
            self.id,
            self.kind.into_bound_py_any(py)?.repr()?,
            self.status.into_bound_py_any(py)?.repr()?
        ))
    }
}

/// The kind of a task.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(
    name = "TaskKind",
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    frozen,
    eq,
    hash
)]
pub(crate) enum PyTaskKind {
    Sql,
    PythonModel,
    PythonExpectation,
    TableWrite,
    Unknown,
}

/// The status of a task.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(
    name = "TaskStatus",
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    frozen,
    eq,
    hash
)]
pub(crate) enum PyTaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cached,
    Cancelled,
    Unknown,
}

/// Why a task failed.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(
    name = "TaskFailure",
    module = "bauplan.schema",
    rename_all = "SCREAMING_SNAKE_CASE",
    frozen,
    eq,
    hash
)]
pub(crate) enum PyTaskFailure {
    User,
    ExpectationFailed,
    Internal,
    Unknown,
}

/// An artifact a task reads or writes.
#[derive(Clone)]
#[pyclass(name = "TaskArtifact", module = "bauplan.schema", frozen)]
pub(crate) struct PyTaskArtifact {
    #[pyo3(get)]
    id: String,
    schema: Arc<ArrowSchema>,
}

impl From<job::TaskArtifact> for PyTaskArtifact {
    fn from(artifact: job::TaskArtifact) -> Self {
        Self {
            id: artifact.id,
            schema: Arc::new(artifact.schema),
        }
    }
}

#[pymethods]
impl PyTaskArtifact {
    /// The schema of the artifact, a `pyarrow.Schema`.
    #[getter]
    fn schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let schema = Schema::try_from((*self.schema).clone())
            .map_err(|err| BauplanError::new_err(format!("invalid artifact schema: {err}")))?;
        pyo3_arrow::PySchema::new(Arc::new(schema)).into_pyarrow(py)
    }
}

/// Resource usage of a task. Unavailable metrics are `None`.
#[derive(Clone)]
#[pyclass(name = "TaskStats", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyTaskStats {
    cpu_time_ms: Option<u64>,
    memory_peak_bytes: Option<u64>,
    memory_avg_bytes: Option<u64>,
}

/// A task in a job's execution plan.
#[derive(Clone)]
#[pyclass(name = "Task", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyTask {
    id: String,
    kind: PyTaskKind,
    description: String,
    status: PyTaskStatus,
    inputs: Vec<PyTaskArtifact>,
    outputs: Vec<PyTaskArtifact>,
    /// The declarations in the code snapshot the task derives from.
    provenance: Vec<PySourceRef>,
    /// The Longbow public key, in z32, for streaming stdout and stderr.
    /// Only returned when creating a run, for tasks that execute user code.
    longbow_public_key: Option<String>,
    stats: PyTaskStats,
    /// Why the task failed, or `None` if its status is not `FAILED`.
    failure: Option<PyTaskFailure>,
    /// The diagnostic for a failure in user code.
    error: Option<PyDiagnostic>,
    exit_code: Option<i32>,
    created_at: DateTime<Utc>,
    scheduled_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
}

#[pymethods]
impl PyTask {
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(format!(
            "Task(id={:?}, kind={}, status={})",
            self.id,
            self.kind.into_bound_py_any(py)?.repr()?,
            self.status.into_bound_py_any(py)?.repr()?
        ))
    }
}

impl From<job::Task> for PyTask {
    fn from(task: job::Task) -> Self {
        let kind = match task.kind {
            TaskKind::Sql => PyTaskKind::Sql,
            TaskKind::PythonModel => PyTaskKind::PythonModel,
            TaskKind::PythonExpectation => PyTaskKind::PythonExpectation,
            TaskKind::TableWrite => PyTaskKind::TableWrite,
            TaskKind::Unknown(_) => PyTaskKind::Unknown,
        };
        let (status, failure) = match task.status {
            TaskStatus::Pending => (PyTaskStatus::Pending, None),
            TaskStatus::Running => (PyTaskStatus::Running, None),
            TaskStatus::Completed => (PyTaskStatus::Completed, None),
            TaskStatus::Failed(failure) => (PyTaskStatus::Failed, Some(failure)),
            TaskStatus::Cached => (PyTaskStatus::Cached, None),
            TaskStatus::Cancelled => (PyTaskStatus::Cancelled, None),
            TaskStatus::Unknown(_) => (PyTaskStatus::Unknown, None),
        };
        let (failure, error) = match failure {
            Some(TaskFailure::User { error }) => (Some(PyTaskFailure::User), Some(error.into())),
            Some(TaskFailure::ExpectationFailed) => (Some(PyTaskFailure::ExpectationFailed), None),
            Some(TaskFailure::Internal) => (Some(PyTaskFailure::Internal), None),
            Some(TaskFailure::Unknown(_)) => (Some(PyTaskFailure::Unknown), None),
            None => (None, None),
        };

        Self {
            id: task.id,
            kind,
            description: task.description,
            inputs: task.inputs.into_iter().map(Into::into).collect(),
            outputs: task.outputs.into_iter().map(Into::into).collect(),
            provenance: task.provenance.into_iter().map(Into::into).collect(),
            longbow_public_key: task.longbow_public_key,
            stats: PyTaskStats {
                cpu_time_ms: task.stats.cpu_time_ms,
                memory_peak_bytes: task.stats.memory_peak_bytes,
                memory_avg_bytes: task.stats.memory_avg_bytes,
            },
            status,
            failure,
            error,
            exit_code: task.exit_code,
            created_at: task.created_at,
            scheduled_at: task.scheduled_at,
            started_at: task.started_at,
            finished_at: task.finished_at,
        }
    }
}

/// A presigned URL for downloading a file from storage.
#[derive(Clone)]
#[pyclass(name = "PresignedUrl", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyPresignedUrl {
    url: String,
    /// When the URL expires.
    expires_at: DateTime<Utc>,
}

impl From<job::PresignedUrl> for PyPresignedUrl {
    fn from(url: job::PresignedUrl) -> Self {
        Self {
            url: url.url,
            expires_at: url.expires_at,
        }
    }
}

/// Presigned URLs for a task's stdout and stderr.
#[pyclass(name = "TaskLogs", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyTaskLogs {
    stdout: PyPresignedUrl,
    stderr: PyPresignedUrl,
}

impl From<job::TaskLogs> for PyTaskLogs {
    fn from(logs: job::TaskLogs) -> Self {
        Self {
            stdout: logs.stdout.into(),
            stderr: logs.stderr.into(),
        }
    }
}

/// A task's stdout and stderr as text.
#[pyclass(name = "TaskLogContents", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyTaskLogContents {
    stdout: String,
    stderr: String,
}

/// A job with its execution plan.
#[pyclass(name = "JobWithTasks", module = "bauplan.schema", frozen, extends = PyJob, get_all)]
pub(crate) struct PyJobWithTasks {
    tasks: Vec<PyTask>,
}

impl PyJobWithTasks {
    pub(super) fn new(py: Python<'_>, job: job::JobWithTasks) -> PyResult<Py<Self>> {
        let tasks = job.tasks.into_iter().map(Into::into).collect();
        Py::new(py, (Self { tasks }, PyJob::from(job.job)))
    }
}

impl Client {
    fn download_presigned(&self, py: Python<'_>, url: &str, what: &str) -> PyResult<Vec<u8>> {
        let data = py.detach(|| {
            crate::job::download_presigned(&self.agent, url)?
                .with_config()
                .read_to_vec()
        });
        py.check_signals()?;
        data.map_err(|err| {
            let message = format!("failed to download {what}: {err}");
            match err {
                ureq::Error::Timeout(_) => PyTimeoutError::new_err(message),
                ureq::Error::StatusCode(status) => {
                    PyErr::new::<BauplanStatusError, _>((status, message))
                }
                _ => BauplanError::new_err(message),
            }
        })
    }
}

#[pymethods]
impl Client {
    /// List jobs, newest first.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// for job in client.list_jobs(limit=10):
    ///     print(job.id, job.kind, job.status)
    /// ```
    ///
    /// Parameters:
    ///     owned: If set to `True`, only the jobs of the caller.
    ///     limit: Optional, max number of jobs to get.
    /// Returns:
    ///     An iterator over `bauplan.schema.Job` objects.
    ///
    /// Raises:
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (*, owned: "bool" = false, limit: "int | None" = None) -> "typing.Iterator[Job]")]
    fn list_jobs(
        &self,
        py: Python<'_>,
        owned: bool,
        limit: Option<usize>,
    ) -> PyResult<PyPaginator> {
        let client = self.jobs();
        PyPaginator::new::<_, PyJob, _>(py, limit, move |py, pagination_token, limit| {
            let query = ListQuery {
                pagination_token: pagination_token.map(str::to_owned),
                limit: limit.and_then(|limit| u32::try_from(limit).ok()),
                filters: JobFilters { owned },
            };
            py.detach(|| client.list_jobs(query)).map_err(api_error)
        })
    }

    /// Get a job and its tasks by job ID.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// job = client.get_job(my_job.id)
    /// print(job.status)
    ///
    /// if job.failure is not None:
    ///     print(job.failure)
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the job.
    /// Returns:
    ///     A `bauplan.schema.JobWithTasks` object.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot read the job.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (job_id: "str") -> "JobWithTasks")]
    fn get_job(&self, py: Python<'_>, job_id: String) -> PyResult<Py<PyJobWithTasks>> {
        let client = self.jobs();
        let result = py.detach(|| client.get_job(job_id)).map_err(api_error)?;
        PyJobWithTasks::new(py, result)
    }

    /// Wait for a job to finish without streaming logs.
    ///
    /// If the job fails or is cancelled, the exception includes the job in `exc.job`.
    /// Interrupting the wait leaves the job running.
    ///
    /// ```python
    /// #! client = bauplan.Client()
    /// #! job_id = "e6b14740-5f6d-41eb-98b7-dc6ca5e23df8"
    /// job = client.wait_for_job(job_id)
    /// print(job.status)
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the job.
    /// Returns:
    ///     The completed `bauplan.schema.JobWithTasks`.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobFailedError`: if the job failed.
    ///     `bauplan.exceptions.JobCancelledError`: if the job was cancelled.
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot read the job.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (job_id: "str") -> "JobWithTasks")]
    fn wait_for_job(&self, py: Python<'_>, job_id: String) -> PyResult<Py<PyJobWithTasks>> {
        let client = self.jobs();
        let job = py.detach(|| {
            let check_signals = || Ok(Python::attach(|py| py.check_signals())?);
            let mut job = crate::job::retry_get(|| client.get_job(job_id.clone()), check_signals)
                .with_context(|| format!("failed to get the status of job {job_id}"))
                .map_err(|err| wait_error(err, None))?;
            let result = crate::job::poll(&client, &mut job, |_| check_signals());
            completed_job(job, result)
        })?;
        PyJobWithTasks::new(py, job)
    }

    /// Get a presigned URL for a run's code snapshot.
    ///
    /// In most cases, use `Client.download_job_snapshot` to open the snapshot directly.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// snapshot = client.get_job_snapshot(my_job.id)
    /// print(snapshot.expires_at)
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the run.
    /// Returns:
    ///     A `bauplan.schema.PresignedUrl` with the URL and its expiration time.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist or is not a run.
    ///     `bauplan.exceptions.SnapshotNotFoundError`: if the job has no snapshot.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot read the snapshot.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (job_id: "str") -> "PresignedUrl")]
    fn get_job_snapshot(&self, py: Python<'_>, job_id: String) -> PyResult<PyPresignedUrl> {
        let client = self.jobs();
        let snapshot = py.detach(|| client.get_job_snapshot(job_id));
        py.check_signals()?;
        Ok(snapshot.map_err(api_error)?.into())
    }

    /// Download a run's code snapshot as an in-memory ZIP archive.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// with client.download_job_snapshot(my_job.id) as snapshot:
    ///     print(snapshot.namelist())
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the run.
    /// Returns:
    ///     A `zipfile.ZipFile` opened for reading.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist or is not a run.
    ///     `bauplan.exceptions.SnapshotNotFoundError`: if the job has no snapshot.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot read the snapshot.
    ///     `bauplan.exceptions.BauplanStatusError`: if storage returns an HTTP error.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the download fails.
    ///     `zipfile.BadZipFile`: if the snapshot is not a valid ZIP archive.
    #[pyo3(signature = (job_id: "str") -> "zipfile.ZipFile")]
    fn download_job_snapshot(&self, py: Python<'_>, job_id: String) -> PyResult<Py<PyAny>> {
        let snapshot = self.get_job_snapshot(py, job_id)?;
        let data = self.download_presigned(py, &snapshot.url, "the snapshot")?;
        let buffer = py.import("io")?.call_method1("BytesIO", (data,))?;
        Ok(py
            .import("zipfile")?
            .call_method1("ZipFile", (buffer,))?
            .unbind())
    }

    /// Get presigned URLs for a task's stdout and stderr.
    ///
    /// In most cases, use `Client.download_task_logs` to read the logs directly.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// #! my_task: bauplan.schema.Task = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// logs = client.get_task_logs(my_job.id, my_task.id)
    /// print(logs.stdout.expires_at)
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the job.
    ///     task_id: The ID of a task in the job.
    /// Returns:
    ///     A `bauplan.schema.TaskLogs` object with a `bauplan.schema.PresignedUrl` for each stream.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
    ///     `bauplan.exceptions.TaskNotFoundError`: if the task does not exist in the job.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot read the logs.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (job_id: "str", task_id: "str") -> "TaskLogs")]
    fn get_task_logs(
        &self,
        py: Python<'_>,
        job_id: String,
        task_id: String,
    ) -> PyResult<PyTaskLogs> {
        let client = self.jobs();
        let logs = py.detach(|| client.get_task_logs((job_id, task_id)));
        py.check_signals()?;
        Ok(logs.map_err(api_error)?.into())
    }

    /// Download a task's stdout and stderr as text.
    ///
    /// This loads both streams into memory. For large logs, use `Client.get_task_logs`
    /// and read the files in chunks from the presigned URLs.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.JobWithTasks = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// if my_job.failed_task_id is not None:
    ///     logs = client.download_task_logs(my_job.id, my_job.failed_task_id)
    ///     print(logs.stderr)
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the job.
    ///     task_id: The ID of a task in the job.
    /// Returns:
    ///     A `bauplan.schema.TaskLogContents` object with `stdout` and `stderr` as UTF-8 strings.
    ///     Invalid UTF-8 sequences are replaced with the Unicode replacement character.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
    ///     `bauplan.exceptions.TaskNotFoundError`: if the task does not exist in the job.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.ForbiddenError`: if the user cannot read the logs.
    ///     `bauplan.exceptions.BauplanStatusError`: if storage returns an HTTP error.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when a download fails.
    #[pyo3(signature = (job_id: "str", task_id: "str") -> "TaskLogContents")]
    fn download_task_logs(
        &self,
        py: Python<'_>,
        job_id: String,
        task_id: String,
    ) -> PyResult<PyTaskLogContents> {
        let logs = self.get_task_logs(py, job_id, task_id)?;
        let download = |url: &str, stream: &str| -> PyResult<String> {
            let data = self.download_presigned(py, url, stream)?;
            Ok(String::from_utf8(data)
                .unwrap_or_else(|err| String::from_utf8_lossy(err.as_bytes()).into_owned()))
        };

        Ok(PyTaskLogContents {
            stdout: download(&logs.stdout.url, "stdout")?,
            stderr: download(&logs.stderr.url, "stderr")?,
        })
    }

    /// Cancel a job and return the updated job.
    ///
    /// If the job has already finished, its status stays unchanged.
    ///
    /// ```python
    /// #! my_job: bauplan.schema.Job = ...  # type: ignore[assignment]
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// job = client.cancel_job(my_job.id)
    /// print(job.status)
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the job to cancel.
    /// Returns:
    ///     A `bauplan.schema.Job` object.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
    ///     `bauplan.exceptions.ForbiddenError`: if the user can't cancel jobs.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (job_id: "str") -> "Job")]
    fn cancel_job(&self, py: Python<'_>, job_id: String) -> PyResult<PyJob> {
        let client = self.jobs();
        let job = py.detach(|| client.cancel_job(job_id)).map_err(api_error)?;
        Ok(job.into())
    }
}
