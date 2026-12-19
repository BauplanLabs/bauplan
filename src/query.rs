//! Read a query result from the runner that produced it.

use std::{collections::HashSet, time::Duration};

use anyhow::{Context, bail};
use arrow_array::{RecordBatchIterator, RecordBatchReader};
use arrow_schema::ArrowError;
use bauplan_api::job::{ArtifactPreview, Job, JobApiClient, JobStatus, JobWithTasks};
use bauplan_longbow::{BauplanPreset, iroh};
use futures::StreamExt;

use crate::diagnostic::failure_message;
use crate::job::{retry_get, wait};

/// Wait for the query to finish and open its Arrow stream.
pub fn results(
    client: &JobApiClient,
    job: JobWithTasks,
    max_rows: Option<u64>,
    mut check_interrupt: impl FnMut(&Job) -> anyhow::Result<()>,
) -> anyhow::Result<(JobWithTasks, Box<dyn RecordBatchReader + Send>)> {
    let job = wait(client, job, |job| check_interrupt(&job.job))?;
    let id = &job.job.id;
    match &job.job.status {
        JobStatus::Completed => {}
        JobStatus::Failed(reason) => bail!("{}", failure_message(&job, reason)),
        JobStatus::Cancelled => bail!("query {id} was cancelled"),
        JobStatus::Running | JobStatus::Unknown(_) => {
            bail!("could not confirm whether query {id} succeeded")
        }
    }

    let batches = open_results(client, &job, max_rows, check_interrupt)?;
    Ok((job, batches))
}

pub(crate) fn open_results(
    client: &JobApiClient,
    job: &JobWithTasks,
    max_rows: Option<u64>,
    mut check_interrupt: impl FnMut(&Job) -> anyhow::Result<()>,
) -> anyhow::Result<Box<dyn RecordBatchReader + Send>> {
    let id = &job.job.id;
    // The result is the only output that no other task reads.
    let input_ids: HashSet<_> = job
        .tasks
        .iter()
        .flat_map(|task| &task.inputs)
        .map(|input| input.id.as_str())
        .collect();
    let mut result = None;
    for task in &job.tasks {
        for output in &task.outputs {
            if input_ids.contains(output.id.as_str()) {
                continue;
            }
            if result.is_some() {
                bail!("query {id} produced more than one result");
            }
            result = Some((task, output));
        }
    }
    let Some((task, output)) = result else {
        bail!("query {id} produced no result");
    };

    let location = retry_get(
        || client.get_task_output_location((id.clone(), task.id.clone(), output.id.clone())),
        || check_interrupt(&job.job),
    )
    .with_context(|| format!("failed to locate results for query {id}"))?;
    check_interrupt(&job.job)?;
    // The query has already finished, so there's nothing left to cancel.
    drop(check_interrupt);

    fetch_results(location, &output.id, max_rows)
        .with_context(|| format!("failed to fetch results for query {id}"))
}

fn fetch_results(
    location: ArtifactPreview,
    artifact_id: &str,
    max_rows: Option<u64>,
) -> anyhow::Result<Box<dyn RecordBatchReader + Send>> {
    let key = iroh::PublicKey::from_z32(&location.longbow_public_key)?;
    let preset = BauplanPreset::default();
    let addr = preset.add_relay_urls(iroh::EndpointAddr::new(key));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let (endpoint, schema, mut stream) = runtime.block_on(async {
        let endpoint = iroh::Endpoint::bind(preset).await?;
        let (schema, stream) = tokio::time::timeout(
            Duration::from_secs(30),
            bauplan_longbow::fetch_query_results(
                &endpoint,
                addr,
                artifact_id,
                &location.bearer_token,
                max_rows,
            ),
        )
        .await
        .context("timed out fetching query results")??;
        anyhow::Ok((endpoint, schema, stream))
    })?;

    let batches = std::iter::from_fn(move || {
        // Keep the connection alive until the reader is dropped.
        let _endpoint = &endpoint;
        runtime
            .block_on(stream.next())
            .map(|batch| batch.map_err(|err| ArrowError::ExternalError(Box::new(err))))
    })
    .fuse();
    Ok(Box::new(RecordBatchIterator::new(batches, schema)))
}
