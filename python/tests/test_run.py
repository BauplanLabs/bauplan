"""Tests for run operations."""

import time
from typing import Any

import bauplan
import pytest


@pytest.fixture
def client() -> bauplan.Client:
    return bauplan.Client()


def test_dry_run(client: bauplan.Client):
    job = client.run(
        project_dir="tests/fixtures/simple_taxi_dag",
        ref="main",
        dry_run=True,
    )

    assert isinstance(job, bauplan.schema.JobWithTasks)
    assert job.status == bauplan.JobStatus.COMPLETED
    assert job.failure is None
    assert job.finished_at is not None
    assert job.run is not None
    assert job.run.dry_run is True
    assert job.run.cache is True


@pytest.mark.parametrize(
    "skip_expectations,expected_status",
    [(False, bauplan.JobStatus.FAILED), (True, bauplan.JobStatus.COMPLETED)],
)
def test_skip_expectations(
    client: bauplan.Client, skip_expectations: bool, expected_status: bauplan.JobStatus
) -> None:
    job = client.run(
        project_dir="tests/fixtures/failing_expectation",
        ref="main",
        dry_run=True,
        cache=False,
        skip_expectations=skip_expectations,
    )

    assert job.status == expected_status


@pytest.mark.parametrize("option", ["dry_run", "cache", "skip_expectations", "preview"])
@pytest.mark.parametrize("value", [None, "on", "off"])
def test_run_rejects_non_boolean(
    client: bauplan.Client, option: str, value: Any
) -> None:
    """Reject legacy strings and None before submitting a run."""
    with pytest.raises(TypeError):
        client.run(
            project_dir="tests/fixtures/failing_expectation",
            ref="main",
            **{option: value},
        )


def test_dry_run_tasks(client: bauplan.Client):
    job = client.run(
        project_dir="tests/fixtures/simple_taxi_dag",
        ref="main",
        dry_run=True,
        cache=False,
    )

    assert any(task.started_at is not None for task in job.tasks)
    assert any(task.finished_at is not None for task in job.tasks)


def test_detach(client: bauplan.Client):
    job = client.run(
        project_dir="tests/fixtures/simple_taxi_dag",
        ref="main",
        dry_run=True,
        cache=False,
        detach=True,
    )

    assert isinstance(job, bauplan.schema.JobWithTasks)
    assert job.id

    # Poll until the detached job finishes.
    for _ in range(120):
        job = client.get_job(job.id)
        if job.status in (
            bauplan.JobStatus.COMPLETED,
            bauplan.JobStatus.CANCELLED,
            bauplan.JobStatus.FAILED,
        ):
            break
        time.sleep(1)

    assert job.run is not None
    assert job.run.dry_run is True
    assert job.run.cache is False
    assert job.run.commit is None
    assert job.status == bauplan.JobStatus.COMPLETED
    assert all(isinstance(task, bauplan.schema.Task) for task in job.tasks)


def test_cancel_job(client: bauplan.Client):
    job = client.run(
        project_dir="tests/fixtures/long_running_dag",
        ref="main",
        cache=False,
        detach=True,
        dry_run=True,
    )

    time.sleep(3)
    cancelled = client.cancel_job(job.id)
    assert cancelled.id == job.id
    assert cancelled.status in (
        bauplan.JobStatus.CANCELLING,
        bauplan.JobStatus.CANCELLED,
    )

    # Poll until the job finishes.
    for _ in range(120):
        job = client.get_job(job.id)
        if job.status in (
            bauplan.JobStatus.COMPLETED,
            bauplan.JobStatus.CANCELLED,
            bauplan.JobStatus.FAILED,
        ):
            break
        time.sleep(1)

    assert job.status == bauplan.JobStatus.CANCELLED
