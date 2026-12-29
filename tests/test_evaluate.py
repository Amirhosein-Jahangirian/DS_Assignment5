import json

from jobs.evaluate import evaluate


def test_counts_add_up(spark, lake):
    rules = json.load(open("config/rules.json"))
    report = evaluate(spark, lake, "r1", rules, ["2022-09-02"])
    for row in report["results"]:
        assert row["true_positives"] + row["false_positives"] == row["selected"]
    assert report["results"][0]["laundering"] == 1
