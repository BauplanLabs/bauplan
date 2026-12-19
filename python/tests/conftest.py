import bauplan
import pytest


@pytest.fixture(scope="session")
def username() -> str:
    name = bauplan.Client().get_caller_identity().username
    assert name.strip()
    return name
