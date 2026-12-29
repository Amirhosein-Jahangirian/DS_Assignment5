import json

from tools.case_log import open_case
from tools.experiments import BASE, DATE, LATE, RULES, deliver, process
from tools.handover import draft


def test_displaced_case_is_explained(spark, tmp_path):
    rules = {**RULES, "queue_size": 3}
    deliver(spark, tmp_path, "main.csv", BASE, "2022-09-02T07:00:00Z")
    process(spark, tmp_path, "v1", "2022-09-02T08:00:00Z", rules)
    open_case(tmp_path / "published", tmp_path / "cases", DATE, 3)
    deliver(spark, tmp_path, "late.csv", LATE, "2022-09-02T09:15:00Z")
    # The manifest records the rules file, so give it the same capacity.
    (tmp_path / "rules.json").write_text(json.dumps(rules))
    import tools.experiments as experiments
    experiments.RULES_FILE, original = str(tmp_path / "rules.json"), experiments.RULES_FILE
    try:
        process(spark, tmp_path, "v2", "2022-09-02T09:30:00Z", rules)
    finally:
        experiments.RULES_FILE = original
    note = draft(spark, tmp_path, DATE, "v1", "v2", 3, tmp_path / "cases")
    assert "Finish the review you started" in note and "Work already recorded" in note
