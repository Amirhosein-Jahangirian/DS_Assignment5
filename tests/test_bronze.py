import shutil

import pytest

from jobs.bronze import ingest
from jobs.session import get_spark
from tools.make_sample import ROWS, write_sample


@pytest.fixture(scope="module")
def spark():
    session = get_spark("tests")
    yield session
    session.stop()


def test_replay_adds_nothing_and_twins_survive(spark, tmp_path):
    original, renamed, lake = tmp_path / "day.csv", tmp_path / "renamed.csv", tmp_path / "lake"
    write_sample(original)
    shutil.copy(original, renamed)

    first = ingest(spark, original, "2022-09-02T07:00:00Z", lake)
    replay = ingest(spark, renamed, "2022-09-02T08:00:00Z", lake)
    retry = ingest(spark, original, "2022-09-02T07:00:00Z", lake)

    bronze = spark.read.parquet(str(lake / "bronze"))
    assert (first["rows_added"], replay["rows_added"]) == (len(ROWS), 0)
    assert retry == first
    assert bronze.count() == len(ROWS)
    assert bronze.filter(bronze.raw_line == ROWS[2]).count() == 2
    assert [r.raw_line for r in bronze.orderBy("row_number").collect()] == ROWS
    assert len(list((lake / "bronze_deliveries").glob("*.json"))) == 2
