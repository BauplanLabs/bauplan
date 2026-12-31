//! Job endpoints.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use gropius::{Binary, Body, MultipartBody, Path, Query, Request};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

use crate::arrow_schema::ArrowSchema;
use crate::diagnostic::{Diagnostic, SourceRef};
use crate::error::{ErrorEnvelope, GenericError};
use crate::model::{CatalogContext, CommitOptions, CommitRef};
use crate::pagination::{ListQuery, Page};

/// Filters for the list of jobs.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct JobFilters {
    /// Only jobs submitted by the current user.
    #[serde(
        default,
        skip_serializing_if = "std::ops::Not::not",
        deserialize_with = "crate::pagination::query_bool"
    )]
    pub owned: bool,
}

/// An execution of a Bauplan pipeline or query.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct Job {
    /// The job ID.
    pub id: String,
    /// The status of the job.
    pub status: JobStatus,
    /// Any diagnostics from the planner. These can include hard errors,
    /// warnings, and tips for the user.
    pub diagnostics: Vec<Diagnostic>,
    /// The type-specific details of the job.
    #[serde(flatten)]
    pub details: JobDetails,
    /// The priority of the job, from 1 to 10, where 10 is the highest.
    pub priority: u8,
    /// When the job was created.
    pub created_at: DateTime<Utc>,
    /// When the job must stop, if a deadline was set.
    pub deadline: Option<DateTime<Utc>>,
    /// When the job finished.
    pub finished_at: Option<DateTime<Utc>>,
}

/// A job together with its tasks.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct JobWithTasks {
    /// The job.
    #[serde(flatten)]
    pub job: Job,
    /// The tasks of the job.
    pub tasks: Vec<Task>,
}

/// The type-specific details of a job.
#[derive(Debug, Clone, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum JobDetails {
    /// A pipeline run.
    Run(RunDetails),
    /// A SQL query.
    Query(QueryDetails),
    /// A job type this client does not know yet.
    #[serde(untagged)]
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

// A flattened enum also sees any new fields on Job. Match the known keys
// without requiring them to be the only fields left in the response.
impl<'de> Deserialize<'de> for JobDetails {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Details {
            Run { run: RunDetails },
            Query { query: QueryDetails },
            Unknown(serde_json::Value),
        }

        Ok(match Details::deserialize(deserializer)? {
            Details::Run { run } => Self::Run(run),
            Details::Query { query } => Self::Query(query),
            Details::Unknown(value) => Self::Unknown(value),
        })
    }
}

/// The run-specific details of a job.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunDetails {
    /// The snapshot the job executes.
    pub snapshot_id: String,
    /// The commit the job reads from, resolved at planning time.
    pub base_commit: Option<CommitRef>,
    /// A transactional branch created for the run. Transactional branches are
    /// created for each job that writes, and merged when the job succeeds, so
    /// that any collected writes within a DAG are merged atomically.
    pub transaction_branch: Option<String>,
    /// The commit produced by the job's writes.
    pub commit: Option<CommitRef>,
    /// The spec of the run.
    #[serde(flatten)]
    pub spec: RunSpec,
}

/// The query-specific details of a job.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct QueryDetails {
    /// The commit the query reads from, resolved at planning time.
    pub base_commit: Option<CommitRef>,
    /// The spec of the query.
    #[serde(flatten)]
    pub spec: QuerySpec,
}

/// The status of a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// Tasks are executing.
    Running,
    /// All tasks completed successfully.
    Completed,
    /// A failure stopped the job.
    Failed(JobFailure),
    /// The job was cancelled.
    Cancelled,
    /// A status this client does not know yet.
    #[serde(untagged)]
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

/// Why a job failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum JobFailure {
    /// An error occurred validating and planning the user-submitted code or
    /// query.
    Planning,
    /// One or more tasks failed at runtime.
    Task {
        /// The ID of one of the tasks that failed, usually the first.
        task_id: String,
    },
    /// An unexpected platform error occurred.
    Internal,
    /// The run's changes conflicted with changes on the target branch.
    MergeConflict,
    /// The target branch no longer pointed to the expected commit at merge time.
    BranchHeadChanged,
    /// A failure this client does not know yet.
    #[serde(untagged)]
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

/// The result of checking a job without creating it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct JobCheck {
    /// Whether the planner could plan the job.
    pub success: bool,
    /// Any diagnostics from the planner. These can include hard errors,
    /// warnings, and tips for the user.
    pub diagnostics: Vec<Diagnostic>,
}

/// A run request contains a JSON `spec` part and a zipped `snapshot` part.
#[derive(JsonSchema)]
pub struct CreateRunBody {
    /// The client-declared spec of the run.
    pub spec: JobRequest<RunSpec>,
    /// The zipped code snapshot.
    pub snapshot: Binary,
}

/// A job specification and its scheduling options.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, garde::Validate)]
#[schemars(rename = "{T}Request")]
pub struct JobRequest<T> {
    /// The run or query to execute.
    #[serde(flatten)]
    #[garde(skip)]
    pub spec: T,
    /// How long the job may take, in seconds. Omit for no deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[garde(range(min = 1))]
    pub timeout_seconds: Option<u32>,
    /// The priority of the job, from 1 to 10, where 10 is the highest.
    #[garde(range(min = 1, max = 10))]
    pub priority: u8,
}

/// The spec of a run job.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RunSpec {
    /// The catalog context to run against.
    #[serde(flatten)]
    pub context: CatalogContext,
    /// Whether to execute the pipeline without writing to the lake.
    #[serde(default)]
    pub dry_run: bool,
    /// Whether to plan the run without its expectations, so none of them runs.
    #[serde(default)]
    pub skip_expectations: bool,
    /// Whether tasks may be skipped when their output is already cached.
    /// Defaults to true.
    #[serde(default = "default_true")]
    pub cache: bool,
    /// Whether to expose the intermediate results of the run to the client.
    #[serde(default)]
    pub preview: bool,
    /// If true, individual steps will wait to finish for the client to
    /// attach in order to stream output. This can increase total job
    /// runtime.
    #[serde(default)]
    pub live: bool,
    /// Typed inputs passed to the pipeline code.
    #[serde(default)]
    pub parameters: BTreeMap<String, ParameterValue>,
    /// Commit options for the commit the run writes.
    #[serde(flatten)]
    pub commit: CommitOptions,
}

/// The spec of a query job.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct QuerySpec {
    /// The SQL to run.
    pub sql: String,
    /// The catalog context to run the query against.
    #[serde(flatten)]
    pub context: CatalogContext,
    /// Whether the result may be served from the cache.
    /// Defaults to true.
    #[serde(default = "default_true")]
    pub cache: bool,
}

fn default_true() -> bool {
    true
}

/// A typed parameter value.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ParameterValue {
    /// A boolean value.
    Bool(bool),
    /// An integer value.
    Int(i64),
    /// A float value.
    Float(f64),
    /// A string value.
    String(String),
    /// A value shape this client does not know yet.
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

/// A presigned URL for downloading a file from storage.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct PresignedUrl {
    /// The URL.
    pub url: String,
    /// When the URL expires.
    pub expires_at: DateTime<Utc>,
}

/// The log files of a task.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct TaskLogs {
    /// The standard output of the task.
    pub stdout: PresignedUrl,
    /// The standard error of the task.
    pub stderr: PresignedUrl,
}

/// A task of a job.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct Task {
    /// The task ID.
    pub id: String,
    /// The kind of task.
    pub kind: TaskKind,
    /// A short, human-readable description of the task.
    pub description: String,
    /// The status of the task.
    pub status: TaskStatus,
    /// The artifacts the task reads.
    pub inputs: Vec<TaskArtifact>,
    /// The artifacts the task writes.
    pub outputs: Vec<TaskArtifact>,
    /// The declarations in the code snapshot the task derives from. A task
    /// may serve several declarations at once, like a scan shared by two
    /// models.
    pub provenance: Vec<SourceRef>,
    /// The Longbow public key, in z32, for streaming stdout and stderr.
    /// Only returned when creating a run, for tasks that execute user code.
    pub longbow_public_key: Option<String>,
    /// The container exit code if the task ran to completion (null while
    /// pending or running, and for cached, cancelled, timed-out, or
    /// failed-to-launch tasks).
    pub exit_code: Option<i32>,
    /// An approximation of the resources the task used.
    pub stats: TaskStats,
    /// When the task was created.
    pub created_at: DateTime<Utc>,
    /// When a runner picked the task up.
    pub scheduled_at: Option<DateTime<Utc>>,
    /// When the task started executing.
    pub started_at: Option<DateTime<Utc>>,
    /// When the task finished.
    pub finished_at: Option<DateTime<Utc>>,
}

/// An approximation of the system resources a task used.
///
/// Each metric is null until the task finishes, if no container ran (e.g.,
/// cached or cancelled), or when container cgroup accounting is unavailable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TaskStats {
    /// Total CPU time consumed across all cores, in milliseconds.
    pub cpu_time_ms: Option<u64>,
    /// Peak total memory charged to the task's cgroup (`memory.peak`), in
    /// bytes, including anonymous memory and page cache. Positive when set.
    pub memory_peak_bytes: Option<u64>,
    /// Sampled average anonymous memory (heap and stack, excluding page cache),
    /// in bytes.
    pub memory_avg_bytes: Option<u64>,
}

/// Information required to fetch the artifact.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ArtifactPreview {
    /// The public key for fetching the artifact, in z32.
    pub longbow_public_key: String,
    /// An authorization token which should be sent with the request.
    pub bearer_token: String,
    /// When the token expires.
    pub expires_at: DateTime<Utc>,
}

/// An artifact a task reads or writes.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TaskArtifact {
    /// The artifact ID.
    pub id: String,
    /// The schema of the artifact.
    pub schema: ArrowSchema,
}

/// The kind of a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TaskKind {
    /// A SQL execution or table scan.
    Sql,
    /// A Python model execution.
    PythonModel,
    /// A Python expectation execution.
    PythonExpectation,
    /// A write to a table.
    TableWrite,
    /// A task kind this client does not know yet.
    #[serde(untagged)]
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

/// The status of a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Waiting to be executed.
    Pending,
    /// Executing.
    Running,
    /// Completed successfully.
    Completed,
    /// A failure stopped the task.
    Failed(TaskFailure),
    /// Skipped; the output was already cached.
    Cached,
    /// The job was cancelled before the task completed.
    Cancelled,
    /// A status this client does not know yet.
    #[serde(untagged)]
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

/// Why a task failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TaskFailure {
    /// A failure in the user code.
    User {
        /// The error in the user code.
        error: Diagnostic,
    },
    /// The task was an expectation which didn't pass.
    ExpectationFailed,
    /// An internal failure of the platform.
    Internal,
    /// A failure this client does not know yet.
    #[serde(untagged)]
    #[schemars(skip)]
    Unknown(serde_json::Value),
}

/// API error returned by `list_jobs`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum ListJobsError {
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `create_run_job`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum CreateRunJobError {
    /// Catalog '{catalog_name}' not found.
    #[api_error(404)]
    CatalogNotFound { catalog_name: String },
    /// Ref '{ref_name}' not found.
    #[api_error(404)]
    RefNotFound { ref_name: String },
    /// Ref '{ref_name}' is not a branch.
    #[api_error(400)]
    NotABranch { ref_name: String },
    /// Branch '{branch_name}' head has moved to '{commit_hash}'.
    #[api_error(409)]
    BranchHeadChanged {
        branch_name: String,
        commit_hash: String,
    },
    /// Planning failed for job '{job_id}'.
    #[api_error(422)]
    PlanningFailed {
        /// The ID of the failed job.
        job_id: String,
        /// The diagnostics produced by the planner.
        diagnostics: Vec<Diagnostic>,
    },
    /// Not implemented.
    #[api_error(501)]
    NotImplemented,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `create_query_job`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum CreateQueryJobError {
    /// Catalog '{catalog_name}' not found.
    #[api_error(404)]
    CatalogNotFound { catalog_name: String },
    /// Ref '{ref_name}' not found.
    #[api_error(404)]
    RefNotFound { ref_name: String },
    /// Planning failed for job '{job_id}'.
    #[api_error(422)]
    PlanningFailed {
        /// The ID of the failed job.
        job_id: String,
        /// The diagnostics produced by the planner.
        diagnostics: Vec<Diagnostic>,
    },
    /// Not implemented.
    #[api_error(501)]
    NotImplemented,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `check_run_job`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum CheckRunJobError {
    /// Catalog '{catalog_name}' not found.
    #[api_error(404)]
    CatalogNotFound { catalog_name: String },
    /// Ref '{ref_name}' not found.
    #[api_error(404)]
    RefNotFound { ref_name: String },
    /// Not implemented.
    #[api_error(501)]
    NotImplemented,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `get_job`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum GetJobError {
    /// Job not found.
    #[api_error(404)]
    JobNotFound,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `cancel_job`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum CancelJobError {
    /// Job not found.
    #[api_error(404)]
    JobNotFound,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `get_job_snapshot`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum GetJobSnapshotError {
    /// Job not found.
    #[api_error(404)]
    JobNotFound,
    /// The job has no snapshot.
    #[api_error(404)]
    SnapshotNotFound,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `get_task_logs`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum GetTaskLogsError {
    /// Job not found.
    #[api_error(404)]
    JobNotFound,
    /// Task not found.
    #[api_error(404)]
    TaskNotFound,
    /// Not implemented.
    #[api_error(501)]
    NotImplemented,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// API error returned by `get_task_output_location`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum GetTaskOutputLocationError {
    /// Artifact not found.
    #[api_error(404)]
    ArtifactNotFound,
    /// Task hasn't started yet.
    #[api_error(409)]
    TaskNotStarted,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// Job operations.
#[gropius::api(tags = ["jobs"], client(cfg(any(feature = "client-reqwest", feature = "client-ureq"))))]
pub trait JobApi {
    /// List jobs, newest first (at most 100 per page).
    #[endpoint(GET, "/v1/jobs")]
    async fn list_jobs(
        &self,
        query: Query<ListQuery<JobFilters>>,
        req: Request,
    ) -> Result<Page<Job>, ListJobsError>;

    /// Plan and create a run job.
    #[endpoint(POST, "/v1/jobs/run")]
    async fn create_run_job(
        &self,
        body: MultipartBody<CreateRunBody>,
        req: Request,
    ) -> Result<JobWithTasks, CreateRunJobError>;

    /// Plan and create a query job.
    #[endpoint(POST, "/v1/jobs/query")]
    async fn create_query_job(
        &self,
        body: Body<JobRequest<QuerySpec>>,
        req: Request,
    ) -> Result<JobWithTasks, CreateQueryJobError>;

    /// Validate a run job without creating it.
    #[endpoint(POST, "/v1/jobs/run/check")]
    async fn check_run_job(
        &self,
        body: MultipartBody<CreateRunBody>,
        req: Request,
    ) -> Result<JobCheck, CheckRunJobError>;

    /// Get a job by ID, with its tasks.
    #[endpoint(GET, "/v1/jobs/{job_id}")]
    async fn get_job(&self, path: Path<String>, req: Request) -> Result<JobWithTasks, GetJobError>;

    /// Cancel a job. Returns immediately with the updated job.
    #[endpoint(POST, "/v1/jobs/{job_id}/cancel")]
    async fn cancel_job(&self, path: Path<String>, req: Request) -> Result<Job, CancelJobError>;

    /// Get a presigned URL to download the job's code snapshot.
    #[endpoint(GET, "/v1/jobs/{job_id}/snapshot")]
    async fn get_job_snapshot(
        &self,
        path: Path<String>,
        req: Request,
    ) -> Result<PresignedUrl, GetJobSnapshotError>;

    /// Get presigned URLs to download the log files of a task.
    #[endpoint(GET, "/v1/jobs/{job_id}/tasks/{task_id}/logs")]
    async fn get_task_logs(
        &self,
        path: Path<(String, String)>,
        req: Request,
    ) -> Result<TaskLogs, GetTaskLogsError>;

    /// Get the information required to load a task's output artifact from the backend.
    #[endpoint(
        GET,
        "/v1/jobs/{job_id}/tasks/{task_id}/outputs/{artifact_id}/location"
    )]
    async fn get_task_output_location(
        &self,
        path: Path<(String, String, String)>,
        req: Request,
    ) -> Result<ArtifactPreview, GetTaskOutputLocationError>;
}

#[cfg(test)]
mod test {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_job_variants_round_trip() -> anyhow::Result<()> {
        let page = json!({"items": [{
            "id": "j",
            "status": "created",
            "priority": 1,
            "deadline": null,
            "created_at": "2026-01-01T00:00:00Z",
            "finished_at": null,
            "diagnostics": [],
            "export": {"table": "trips"}
        }]});

        let jobs: Page<Job> = serde_json::from_value(page.clone())?;
        assert_eq!(serde_json::to_value(jobs)?, page);
        Ok(())
    }

    #[test]
    fn query_with_tasks() {
        let job: JobWithTasks = serde_json::from_value(json!({
            "id": "j",
            "status": "running",
            "priority": 7,
            "deadline": null,
            "extra": true,
            "created_at": "2026-01-01T00:00:00Z",
            "diagnostics": [],
            "query": {"sql": "select 1"},
            "tasks": [{
                "id": "t",
                "kind": {"type": "sql"},
                "description": "select 1",
                "status": "pending",
                "inputs": [],
                "outputs": [],
                "provenance": [],
                "stats": {},
                "created_at": "2026-01-01T00:00:00Z"
            }]
        }))
        .unwrap();

        assert!(matches!(job.job.details, JobDetails::Query(_)));
        assert_eq!(job.job.deadline, None);
        assert_eq!(job.job.priority, 7);
        assert_eq!(job.tasks[0].kind, TaskKind::Sql);
    }

    #[test]
    fn run_with_commit_options() {
        let job: Job = serde_json::from_value(json!({
            "id": "j",
            "status": "running",
            "created_at": "2026-01-01T00:00:00Z",
            "diagnostics": [],
            "deadline": "2026-01-01T00:10:00Z",
            "extra": true,
            "priority": 5,
            "run": {
                "snapshot_id": "s",
                "skip_expectations": true,
                "message": "update tables",
                "expected_head": "abc"
            }
        }))
        .unwrap();

        assert_eq!(
            job.deadline,
            Some(job.created_at + chrono::Duration::minutes(10))
        );
        assert_eq!(job.priority, 5);
        let JobDetails::Run(run) = job.details else {
            panic!("expected a run");
        };
        assert!(run.spec.skip_expectations);
        assert_eq!(run.spec.commit.expected_head.as_deref(), Some("abc"));
    }
}
