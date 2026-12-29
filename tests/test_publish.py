import csv
import json
import shutil

from jobs import publish, quality, queue, summaries
from tests.conftest import LATER

DATE = "2022-09-01"
RULES = "config/rules.json"


def test_publish_is_masked_and_failures_keep_old_version(spark, lake, monkeypatch):
    quality.check(spark, lake, "r1", LATER)
    summaries.build(spark, lake, "r1", DATE)
    queue.build(spark, lake, "r1", json.load(open(RULES)), DATE)
    version = publish.publish(spark, lake, "r1", DATE)
    assert publish.current_version(lake, DATE)["run_id"] == "r1"
    rows = list(csv.DictReader(open(version / "queue.csv")))
    assert rows and all(r["from_ref"].startswith("acct_") for r in rows)

    shutil.copytree(lake / "runs/r1", lake / "runs/r2")
    monkeypatch.setattr(publish, "write_csv", lambda *a: 1 / 0)  # crash in the middle
    try:
        publish.publish(spark, lake, "r2", DATE)
    except ZeroDivisionError:
        pass
    assert publish.current_version(lake, DATE)["run_id"] == "r1"
    assert not (version.parent / "r2").exists()


def test_published_times_are_utc(spark, lake):
    version = lake / "published" / f"date={DATE}" / "versions" / "r1"
    times = [r["event_time"] for r in csv.DictReader(open(version / "queue.csv"))]
    assert times and all(t.startswith(DATE) for t in times)
