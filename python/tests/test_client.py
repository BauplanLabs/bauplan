"""Tests for the Client."""

import pathlib
from concurrent.futures import ThreadPoolExecutor, as_completed

import bauplan
import pytest


def test_version():
    assert bauplan.__version__


def test_api_key_param(tmp_path: pathlib.Path):
    config = tmp_path / "config.yaml"
    config.write_text("profiles:\n  nokey:\n    api_endpoint: https://example.com\n")

    bauplan.Client(
        profile="nokey",
        api_key="bpln_dummy_key",
        config_file_path=str(config),
    )


@pytest.mark.parametrize("timeout", [-1, 0])
def test_invalid_client_timeout(timeout: int):
    with pytest.raises(ValueError, match="client_timeout"):
        bauplan.Client(client_timeout=timeout)


def test_concurrent_queries():
    """A single Client should be usable from multiple threads (#106)."""
    client = bauplan.Client()

    def run_query():
        result = client.query("SELECT COUNT(*) as n from titanic", ref="main")
        return result.to_arrow().read_all()

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(run_query) for i in range(3)]
        results = [f.result().column("n")[0].as_py() for f in as_completed(futures)]

    assert results == [891, 891, 891]
