"""Tests for query operations."""

import bauplan
import pytest


@pytest.fixture
def client() -> bauplan.Client:
    return bauplan.Client()


def test_query_result(client: bauplan.Client):
    sql = "SELECT LocationID, Zone FROM bauplan.taxi_zones LIMIT 5"
    result = client.query(sql, ref="main")
    table = result.to_arrow().read_all()

    assert table.num_rows == 5
    assert table.column_names == ["LocationID", "Zone"]
    assert result.job.kind == bauplan.JobKind.QUERY
    assert result.job.status == bauplan.JobStatus.COMPLETED
    assert result.job.query is not None
    assert result.job.query.sql == sql
    assert result.job.query.base_commit is not None
    assert result.job.query.ref == "main"


def test_failed_query(client: bauplan.Client):
    sql = "SELECT CAST(Zone AS INTEGER) FROM bauplan.taxi_zones LIMIT 1"
    with pytest.raises(bauplan.exceptions.JobFailedError) as exc:
        client.query(sql, ref="main", cache=False)

    job = exc.value.job
    assert job.status == bauplan.JobStatus.FAILED
    assert job.query is not None
    assert job.query.sql == sql
    assert any(task.id == job.failed_task_id for task in job.tasks)


def test_query_to_generator_conversion_error(client: bauplan.Client):
    rows = client.query_to_generator(
        "SELECT DATE '9999-12-31' + INTERVAL '1 day' AS d", ref="main"
    )
    with pytest.raises(bauplan.exceptions.QueryResultError) as exc:
        next(rows)

    assert exc.value.job.status == bauplan.JobStatus.COMPLETED
    assert isinstance(exc.value.__cause__, OverflowError)
    assert exc.value.message == str(exc.value.__cause__)


def test_query_taxi_fhvhv(client: bauplan.Client):
    query = client.query(
        query=(
            "SELECT trip_time, trip_miles FROM taxi_fhvhv"
            " WHERE pickup_datetime >= '2023-01-01T00:00:00-05:00'"
            "   AND pickup_datetime < '2023-01-02T00:00:00-05:00'"
        ),
        ref="main",
        cache=False,
    )
    result = query.to_arrow().read_all()

    assert len(result) == 448004


def test_query_with_ref(client: bauplan.Client):
    query = client.query(
        "SELECT count(*) AS cnt FROM bauplan.taxi_zones",
        ref="main",
    )
    result = query.to_arrow().read_all()

    assert result.num_rows == 1
    count = result.column("cnt").to_pylist()[0]
    assert count is not None and count > 0


def test_query_with_max_rows(client: bauplan.Client):
    query = client.query(
        "SELECT * FROM bauplan.taxi_zones",
        ref="main",
        max_rows=3,
    )
    result = query.to_arrow().read_all()

    assert result.num_rows == 3
