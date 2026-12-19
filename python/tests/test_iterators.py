"""Tests for query_to_generator and PyPaginator functionality."""

import bauplan
import pytest


@pytest.fixture
def client() -> bauplan.Client:
    return bauplan.Client()


def test_query_to_generator(client: bauplan.Client):
    """Verify row contents match expected schema."""
    gen = client.query_to_generator(
        "SELECT PassengerId, Name, Age FROM bauplan.titanic ORDER BY PassengerId",
        ref="main",
    )
    rows = list(gen)

    assert rows[0]["PassengerId"] == 1
    assert rows[0]["Name"]
    assert rows[0]["Age"] > 0

    assert rows[-1]["PassengerId"] == len(rows)


def test_list_tags_pagination(client: bauplan.Client):
    tags = client.list_tags()

    assert hasattr(tags, "__iter__")
    assert hasattr(tags, "__next__")

    # Exhaust iterator (may be empty)
    all_tags = list(tags)
    for t in all_tags:
        assert hasattr(t, "name")
        assert hasattr(t, "commit_hash")


def test_list_namespaces_pagination(client: bauplan.Client):
    namespaces = client.list_namespaces(ref="main")

    assert hasattr(namespaces, "__iter__")
    assert hasattr(namespaces, "__next__")

    all_ns = list(namespaces)
    assert len(all_ns) > 0

    for ns in all_ns:
        assert hasattr(ns, "name")


def test_list_tables_pagination(client: bauplan.Client):
    tables = client.list_tables(ref="main", namespace="bauplan")

    assert tables.commit_hash
    assert hasattr(tables, "__iter__")
    assert hasattr(tables, "__next__")

    all_tables = list(tables)
    assert len(all_tables) > 0

    # titanic should be there
    table_names = [t.name for t in all_tables]
    assert "bauplan.titanic" in table_names


def test_list_tables_with_limit(client: bauplan.Client):
    all_tables = list(client.list_tables(ref="main", namespace="bauplan", limit=5))

    if len(all_tables) < 2:
        pytest.skip("Need at least 2 tables to test limit")

    limited = list(client.list_tables(ref="main", namespace="bauplan", limit=1))
    assert len(limited) == 1


def test_list_jobs(client: bauplan.Client):
    jobs = client.list_jobs(limit=5)
    assert iter(jobs) is jobs
    page = list(jobs)
    assert len(page) <= 5
    for job in page:
        assert isinstance(job, bauplan.schema.Job)
        assert job.id
        assert isinstance(job.kind, bauplan.JobKind)
        assert isinstance(job.status, bauplan.JobStatus)


def test_list_jobs_zero_limit(client: bauplan.Client):
    assert list(client.list_jobs(limit=0)) == []
