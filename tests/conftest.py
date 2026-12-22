import shutil
from pathlib import Path

import pytest


FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(scope="session")
def test_workspace(tmp_path_factory):
    workspace = tmp_path_factory.mktemp("skypoints")

    raw_root = workspace / "raw"
    lake_root = workspace / "lake"

    shutil.copytree(FIXTURES, raw_root)
    lake_root.mkdir()

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("SKYPOINTS_RAW_ROOT", str(raw_root))
        mp.setenv("SKYPOINTS_LAKE_ROOT", str(lake_root))
        mp.setenv("SPARK_MASTER", "local[2]")

        yield workspace


@pytest.fixture(scope="session")
def spark(test_workspace):
    from src.utils.spark_session import (
        create_spark_session
    )

    session = create_spark_session(
        "SkyPoints Automated Tests"
    )

    yield session

    session.stop()