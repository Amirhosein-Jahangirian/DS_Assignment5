import os

import pytest

# Tests use temporary local files, so they never run on the cluster.
os.environ["SPARK_MASTER_URL"] = "local[2]"
LATER = "2030-01-01T00:00:00Z"  # an as-of time after every delivery


@pytest.fixture(scope="session")
def spark():
    from jobs.session import get_spark
    session = get_spark("tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def lake(spark, tmp_path_factory):
    """The sample file taken through Bronze and Silver as run "r1"."""
    from jobs import bronze, silver
    from tools.make_sample import write_sample
    root = tmp_path_factory.mktemp("lake")
    write_sample(root / "day.csv")
    bronze.ingest(spark, root / "day.csv", "2022-09-03T07:00:00Z", root)
    silver.build(spark, root, "r1", LATER)
    return root
