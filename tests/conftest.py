import pytest

from drivelog.config import Paths
from drivelog.synth import make_dataset


@pytest.fixture
def paths(tmp_path):
    return Paths(tmp_path / "data")


@pytest.fixture
def raw(paths):
    make_dataset(paths.raw, routes=2, segments_per_route=2)
    return paths.raw
