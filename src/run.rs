//! Check and run projects.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::bail;
use bauplan_api::gropius::client::MultipartPart;
use bauplan_api::job::{
    JobApiClient, JobDetails, JobRequest, JobWithTasks, ParameterValue, RunSpec, TaskStatus,
};
use bauplan_api::model::{CatalogContext, CommitOptions};
use bauplan_longbow::{BauplanPreset, iroh};
use tokio::io::{AsyncBufReadExt as _, AsyncRead, BufReader};
use tokio::task::JoinSet;

use crate::project::ProjectFile;

/// Build the request to check a project.
pub fn check_request(
    context: CatalogContext,
    parameters: BTreeMap<String, ParameterValue>,
) -> JobRequest<RunSpec> {
    JobRequest {
        spec: RunSpec {
            context,
            parameters,
            skip_expectations: false,
            dry_run: false,
            cache: true,
            preview: false,
            live: false,
            commit: CommitOptions::default(),
        },
        // We share the request with `run`, so we need to set a priority
        // even if `check` doesn't schedule a job.
        priority: 5,
        timeout_seconds: None,
    }
}

/// Build the multipart request body for `check` and `run`.
pub fn body(
    project: &ProjectFile,
    request: JobRequest<RunSpec>,
) -> anyhow::Result<(String, [MultipartPart; 2])> {
    // We reject non-finite floats because serde_json would otherwise
    // serialize them as null.
    for (name, value) in &request.spec.parameters {
        if let ParameterValue::Float(f) = value
            && !f.is_finite()
        {
            bail!("non-finite value for parameter {name:?}");
        }
    }

    let parts = [
        MultipartPart {
            name: "spec".into(),
            content_type: Some("application/json".into()),
            filename: None,
            contents: serde_json::to_vec(&request)?.into(),
        },
        MultipartPart {
            name: "snapshot".into(),
            content_type: Some("application/zip".into()),
            filename: Some("snapshot.zip".into()),
            contents: project.create_code_snapshot()?.into(),
        },
    ];
    Ok((uuid::Uuid::new_v4().to_string(), parts))
}

/// A line of output from user code.
#[derive(Debug, Clone, Copy)]
pub enum LogLine<'a> {
    /// Standard output.
    Stdout(&'a str),
    /// Standard error.
    Stderr(&'a str),
}

/// Wait for a run, streaming output from its tasks when requested.
pub fn wait(
    client: &JobApiClient,
    mut job: JobWithTasks,
    on_poll: impl FnMut(&JobWithTasks) -> anyhow::Result<()>,
    emit: impl Fn(&str, LogLine<'_>) -> anyhow::Result<()> + Send + Sync + 'static,
) -> anyhow::Result<JobWithTasks> {
    poll(client, &mut job, on_poll, emit)?;
    Ok(job)
}

pub(crate) fn poll(
    client: &JobApiClient,
    job: &mut JobWithTasks,
    mut on_poll: impl FnMut(&JobWithTasks) -> anyhow::Result<()>,
    emit: impl Fn(&str, LogLine<'_>) -> anyhow::Result<()> + Send + Sync + 'static,
) -> anyhow::Result<()> {
    if !matches!(&job.job.details, JobDetails::Run(run) if run.spec.live) {
        return crate::job::poll(client, job, on_poll);
    }

    // Only the submission response includes the keys. A task may start much later.
    let mut keys: HashMap<_, _> = job
        .tasks
        .iter()
        .filter_map(|task| {
            let key = task.longbow_public_key.as_ref()?;
            Some((task.id.clone(), key.clone()))
        })
        .collect();
    if keys.is_empty() {
        return crate::job::poll(client, job, on_poll);
    }

    let (runtime, endpoint) = match bind_endpoint() {
        Ok(pair) => pair,
        Err(err) => {
            tracing::warn!("Failed to start streaming logs: {err:#}");
            return crate::job::poll(client, job, on_poll);
        }
    };
    let emit = Arc::new(emit);
    let mut streams = JoinSet::new();
    crate::job::poll(client, job, |job| {
        on_poll(job)?;
        for task in &job.tasks {
            if !matches!(task.status, TaskStatus::Running) {
                continue;
            }
            let Some((id, key)) = keys.remove_entry(&task.id) else {
                continue;
            };

            let endpoint = endpoint.clone();
            let emit = emit.clone();
            let stream = async move {
                if let Err(err) = stream_task(&endpoint, &key, |line| emit(&id, line)).await {
                    tracing::warn!("Failed to stream logs for task {id}: {err:#}");
                }
            };
            streams.spawn_on(stream, runtime.handle());
        }
        Ok(())
    })?;

    // Drain the last lines without waiting indefinitely for an unreachable task.
    runtime.block_on(async {
        let drain = async {
            while let Some(result) = streams.join_next().await {
                if let Err(err) = result {
                    tracing::warn!("Failed to finish streaming task logs: {err}");
                }
            }
        };
        if tokio::time::timeout(Duration::from_secs(1), drain)
            .await
            .is_err()
        {
            tracing::warn!("Timed out waiting for task logs");
            streams.shutdown().await;
        }
    });
    Ok(())
}

fn bind_endpoint() -> anyhow::Result<(tokio::runtime::Runtime, iroh::Endpoint)> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let endpoint = runtime.block_on(iroh::Endpoint::bind(BauplanPreset::default()))?;
    Ok((runtime, endpoint))
}

async fn stream_task(
    endpoint: &iroh::Endpoint,
    key: &str,
    emit: impl Fn(LogLine<'_>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let key = iroh::PublicKey::from_z32(key)?;
    let addr = BauplanPreset::default().add_relay_urls(iroh::EndpointAddr::new(key));
    // The runner can report a task as running before its runtime starts listening.
    let mut task = match bauplan_longbow::attach_task(endpoint, addr.clone()).await {
        Err(err) if err.is_timeout() => bauplan_longbow::attach_task(endpoint, addr).await?,
        result => result?,
    };
    futures::future::try_join(
        read_lines(&mut task.stdout, |s| emit(LogLine::Stdout(s))),
        read_lines(&mut task.stderr, |s| emit(LogLine::Stderr(s))),
    )
    .await?;
    Ok(())
}

async fn read_lines(
    reader: impl AsyncRead + Unpin,
    emit: impl Fn(&str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    while reader.read_until(b'\n', &mut line).await? != 0 {
        // A slow logger or pipe mustn't block the other tasks' connections.
        tokio::task::block_in_place(|| emit(&String::from_utf8_lossy(&line)))?;
        line.clear();
    }
    Ok(())
}
