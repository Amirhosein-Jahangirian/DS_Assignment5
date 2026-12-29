import pytest

from jobs import bronze, quality, silver
from tests.conftest import LATER
from tools.make_sample import HEADER, write_sample


def test_sample_passes(spark, lake):
    assert quality.check(spark, lake, "r1", LATER)["passed"]


def test_missing_column_blocks_until_corrected(spark, tmp_path):
    write_sample(tmp_path / "day.csv")
    bronze.ingest(spark, tmp_path / "day.csv", "2022-09-02T07:00:00Z", tmp_path)

    broken = tmp_path / "broken" / "next.csv"
    broken.parent.mkdir()
    broken.write_text(HEADER.replace(",Payment Format", "")
                      + "\n2022/09/02 05:00,010,A1,020,B1,1.00,Euro,1.00,Euro,0\n", encoding="utf-8")
    bronze.ingest(spark, broken, "2022-09-03T07:00:00Z", tmp_path)
    silver.build(spark, tmp_path, "bad", LATER)
    assert quality.check(spark, tmp_path, "bad", LATER)["bad_files"] == ["next.csv"]
    with pytest.raises(SystemExit):
        quality.require_passed(tmp_path / "runs" / "bad")

    fixed = tmp_path / "next.csv"
    fixed.write_text(HEADER + "\n2022/09/02 05:00,010,A1,020,B1,1.00,Euro,1.00,Euro,ACH,0\n",
                     encoding="utf-8")
    bronze.ingest(spark, fixed, "2022-09-03T09:00:00Z", tmp_path)
    silver.build(spark, tmp_path, "good", LATER)
    assert quality.check(spark, tmp_path, "good", LATER)["passed"]
