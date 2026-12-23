//! Job operations.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::Schema;
use bauplan_api::arrow_schema::ArrowSchema;
use bauplan_api::diagnostic::{Diagnostic, Severity, SourceRef};
use bauplan_api::job::{
    self, JobDetails, JobFailure, JobFilters, JobStatus, ParameterValue, TaskFailure, TaskKind,
    TaskStatus,
};
use bauplan_api::model::CommitRef;
use bauplan_api::pagination::ListQuery;
use chrono::{DateTime, Utc};
use pyo3::{IntoPyObjectExt, prelude::*, types::PyDict};

use super::Client;
use super::exceptions::{BauplanError, api_error};
use super::paginate::{PyPaginator, from_api_page};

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
    Cancelling,
    Completed,
    Failed,
    Cancelled,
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

fn repr_ref(name: Option<&str>) -> String {
    match name {
        Some(name) => format!("{name:?}"),
        None => "None".to_owned(),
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
            ParameterValue::Secret { .. } | ParameterValue::Unknown(_) => {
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
    catalog: Option<String>,
    #[pyo3(get)]
    r#ref: Option<String>,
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
            "RunDetails(snapshot_id={:?}, ref={})",
            self.snapshot_id,
            repr_ref(self.r#ref.as_deref())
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
    catalog: Option<String>,
    #[pyo3(get)]
    r#ref: Option<String>,
    #[pyo3(get)]
    namespace: Option<String>,
    /// The commit resolved at planning time, if known.
    #[pyo3(get)]
    base_commit: Option<PyCommitRef>,
    parameters: BTreeMap<String, ParameterValue>,
    #[pyo3(get)]
    cache: bool,
}

#[pymethods]
impl PyQueryDetails {
    fn __repr__(&self) -> String {
        format!(
            "QueryDetails(ref={}, cache={})",
            repr_ref(self.r#ref.as_deref()),
            if self.cache { "True" } else { "False" }
        )
    }

    #[getter]
    fn parameters<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        parameters(py, &self.parameters)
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
            parameters: spec.parameters,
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
    /// Why the job failed, if it did.
    failure: Option<&'static str>,
    /// The ID of one of the tasks that failed.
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
            JobStatus::Cancelling => (PyJobStatus::Cancelling, None),
            JobStatus::Completed => (PyJobStatus::Completed, None),
            JobStatus::Failed(failure) => (PyJobStatus::Failed, Some(failure)),
            JobStatus::Cancelled => (PyJobStatus::Cancelled, None),
            JobStatus::Unknown(_) => (PyJobStatus::Unknown, None),
        };
        let (failure, failed_task_id) = match failure {
            Some(JobFailure::Planning) => (Some("planning"), None),
            Some(JobFailure::Task { task_id }) => (Some("task"), Some(task_id)),
            Some(JobFailure::Internal) => (Some("internal"), None),
            Some(JobFailure::Unknown(_)) => (Some("unknown"), None),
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
    /// The Longbow public key. Only returned in the job creation response,
    /// to stream stdout and stderr for runs with `live` enabled or to fetch
    /// query results.
    longbow_public_key: Option<String>,
    stats: PyTaskStats,
    failure: Option<&'static str>,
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
            Some(TaskFailure::User { error }) => (Some("user"), Some(error.into())),
            Some(TaskFailure::ExpectationFailed) => (Some("expectation_failed"), None),
            Some(TaskFailure::Internal) => (Some("internal"), None),
            Some(TaskFailure::Unknown(_)) => (Some("unknown"), None),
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
        PyPaginator::new(py, limit, move |py, pagination_token, limit| {
            let query = ListQuery {
                pagination_token: pagination_token.map(str::to_owned),
                limit: limit.and_then(|limit| u32::try_from(limit).ok()),
                filters: JobFilters { owned },
            };
            let page = py.detach(|| client.list_jobs(query));
            Ok(from_api_page::<_, PyJob>(page.map_err(api_error)?))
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
    /// ```
    ///
    /// Parameters:
    ///     job_id: The ID of the job.
    /// Returns:
    ///     A `bauplan.schema.JobWithTasks` object.
    ///
    /// Raises:
    ///     `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = (job_id: "str") -> "JobWithTasks")]
    fn get_job(&self, py: Python<'_>, job_id: String) -> PyResult<Py<PyJobWithTasks>> {
        let client = self.jobs();
        let result = py.detach(|| client.get_job(job_id)).map_err(api_error)?;
        PyJobWithTasks::new(py, result)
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
