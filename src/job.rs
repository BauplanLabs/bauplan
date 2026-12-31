//! Job operations.

use std::{thread, time::Duration};

use anyhow::Context;
use bauplan_api::gropius::{ApiError, client::ClientError};
use bauplan_api::job::{Job, JobApiClient, JobStatus, JobWithTasks};

/// Download a file from a presigned URL.
pub fn download_presigned(agent: &ureq::Agent, url: &str) -> Result<ureq::Body, ureq::Error> {
    // We can't reuse the agent here, as it would send the Bauplan API key to storage.
    let config = agent.config();
    Ok(ureq::get(url)
        .config()
        .tls_config(config.tls_config().clone())
        .timeout_global(config.timeouts().global)
        .build()
        .call()?
        .into_body())
}

fn is_finished(job: &Job) -> bool {
    match job.status {
        JobStatus::Completed | JobStatus::Failed(_) | JobStatus::Cancelled => true,
        JobStatus::Running => false,
        JobStatus::Unknown(_) => job.finished_at.is_some(),
    }
}

/// We only log cancellation errors so the caller can handle the interrupt.
pub fn cancel(client: &JobApiClient, job: &Job) {
    if !is_finished(job)
        && let Err(err) = client.cancel_job(job.id.clone())
    {
        tracing::warn!(
            "Failed to cancel job {}. It may still be running. {}",
            job.id,
            anyhow::Error::new(err).root_cause()
        );
    }
}

fn is_transient(err: &ClientError<impl ApiError>) -> bool {
    match err {
        ClientError::Unexpected { status, .. } => matches!(status.as_u16(), 502..=504),
        ClientError::Api(err) => matches!(err.status_code().as_u16(), 502..=504),
        ClientError::Transport(err) => matches!(
            err,
            ureq::Error::Io(_)
                | ureq::Error::Timeout(_)
                | ureq::Error::HostNotFound
                | ureq::Error::ConnectionFailed
        ),
        _ => false,
    }
}

pub(crate) fn retry_get<T, E: ApiError + std::error::Error + Send + Sync + 'static>(
    mut get: impl FnMut() -> Result<T, ClientError<E>>,
    mut check_interrupt: impl FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<T> {
    let mut retries = 0;
    loop {
        let err = match get() {
            Ok(value) => return Ok(value),
            Err(err) => err,
        };
        // The request may have failed because the user pressed Ctrl-C.
        check_interrupt()?;
        if retries == 3 || !is_transient(&err) {
            return Err(err.into());
        }

        retries += 1;
        thread::sleep(Duration::from_millis(250));
        check_interrupt()?;
    }
}

/// We return the job even if it failed or was cancelled, so the caller
/// can decide how to handle it.
pub fn wait(
    client: &JobApiClient,
    mut job: JobWithTasks,
    on_poll: impl FnMut(&JobWithTasks) -> anyhow::Result<()>,
) -> anyhow::Result<JobWithTasks> {
    poll(client, &mut job, on_poll)?;
    Ok(job)
}

// Keep the last response available to the caller if polling fails.
pub(crate) fn poll(
    client: &JobApiClient,
    job: &mut JobWithTasks,
    mut on_poll: impl FnMut(&JobWithTasks) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let id = job.job.id.clone();
    loop {
        on_poll(job)?;
        if is_finished(&job.job) {
            return Ok(());
        }

        thread::sleep(Duration::from_millis(250));
        on_poll(job)?;
        *job = retry_get(|| client.get_job(id.clone()), || on_poll(job))
            .with_context(|| format!("failed to get the status of job {id}"))?;
    }
}
