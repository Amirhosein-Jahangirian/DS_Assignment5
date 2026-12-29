from tools.experiments import run_all


def test_all_eight(spark, tmp_path):
    failed = [r for r in run_all(spark, tmp_path) if not r["passed"]]
    assert not failed, failed
