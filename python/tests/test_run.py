"""Tests for run operations."""

import logging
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
        detach=False,
    )

    assert isinstance(job, bauplan.schema.JobWithTasks)
    assert job.status == bauplan.JobStatus.COMPLETED
    assert job.failure is None
    assert job.finished_at is not None
    assert job.run is not None
    assert job.run.dry_run is True
    assert job.run.cache is True
    assert job.run.live is True


def test_skip_expectations(client: bauplan.Client):
    job = client.run(
        project_dir="tests/fixtures/failing_expectation",
        ref="main",
        dry_run=True,
        cache=False,
        skip_expectations=True,
    )

    assert client.wait_for_job(job.id).status == bauplan.JobStatus.COMPLETED


def test_failed_expectation(client: bauplan.Client):
    with pytest.raises(bauplan.exceptions.JobFailedError) as exc:
        client.run(
            project_dir="tests/fixtures/failing_expectation",
            ref="main",
            dry_run=True,
            cache=False,
            detach=False,
        )

    job = exc.value.job
    assert job.status == bauplan.JobStatus.FAILED
    assert job.failure == bauplan.JobFailure.TASK
    task = next(t for t in job.tasks if t.id == job.failed_task_id)
    assert task.failure == bauplan.TaskFailure.EXPECTATION_FAILED
    assert client.get_job(job.id).status == bauplan.JobStatus.FAILED

    with pytest.raises(bauplan.exceptions.JobFailedError) as exc:
        client.wait_for_job(job.id)
    assert exc.value.job.id == job.id
    assert exc.value.job.failed_task_id == task.id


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


def test_logger_requires_attached_run(client: bauplan.Client):
    with pytest.raises(ValueError, match="logger requires detach=False"):
        client.run(".", ref="main", logger=logging.getLogger(__name__))


def test_dry_run_tasks(client: bauplan.Client, caplog: pytest.LogCaptureFixture):
    logger = logging.getLogger(__name__)
    caplog.set_level(logging.INFO, logger=logger.name)
    job = client.run(
        project_dir="tests/fixtures/simple_taxi_dag",
        ref="main",
        dry_run=True,
        cache=False,
        detach=False,
        logger=logger,
    )

    task = next(t for t in job.tasks if t.kind == bauplan.TaskKind.PYTHON_MODEL)
    assert any(
        record.name == logger.name
        and record.levelno == logging.INFO
        and getattr(record, "task_id", None) == task.id
        and getattr(record, "stream", None) == "stdout"
        and "num_rows=" in record.getMessage()
        for record in caplog.records
    )
    assert any(task.started_at is not None for task in job.tasks)
    assert any(task.finished_at is not None for task in job.tasks)


def test_detach_by_default(client: bauplan.Client):
    job = client.run(
        project_dir="tests/fixtures/simple_taxi_dag",
        ref="main",
        dry_run=True,
        cache=False,
    )

    assert isinstance(job, bauplan.schema.JobWithTasks)
    assert job.id
    assert job.run is not None
    assert job.run.live is False

    job = client.wait_for_job(job.id)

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
    assert cancelled.status == bauplan.JobStatus.CANCELLED
    with pytest.raises(bauplan.exceptions.JobCancelledError) as exc:
        client.wait_for_job(job.id)
    assert exc.value.job.id == job.id
    assert exc.value.job.status == bauplan.JobStatus.CANCELLED
    assert client.get_job(job.id).status == bauplan.JobStatus.CANCELLED
