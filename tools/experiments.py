"""The eight operational experiments on small inputs. Each records change, expected, observed, proof.

Experiment 6 here simulates a crash in code; tools/experiment6.sh stops a real worker.
"""
import csv
import json
import shutil
import tempfile
from pathlib import Path

from pyspark.sql import functions as F

from jobs import bronze, publish, quality, queue, silver, summaries
from jobs.features import prior_24h
from jobs.session import get_spark
from tools.audit_csv import write_audit
from tools.make_sample import HEADER

LATER = "2030-01-01T00:00:00Z"
DATE = "2022-09-01"
RULES = json.loads(Path("config/rules.json").read_text())
RULES_FILE = "config/rules.json"


def line(when, sender, receiver, amount, label=0, from_bank="010", to_bank="020",
         paid_currency="US Dollar", received=None, received_currency=None):
    return ",".join([f"2022/09/01 {when}", from_bank, sender, to_bank, receiver,
                     received or amount, received_currency or paid_currency,
                     amount, paid_currency, "ACH", str(label)])


BASE = [line("09:00", "A", "B", "10.00"), line("10:00", "A", "C", "10.00"),
        line("11:00", "A", "D", "10.00"), line("12:00", "E", "F", "10.00", from_bank="030"),
        line("13:00", "E", "G", "10.00", from_bank="030")]
# Held by the partner bank: an account busy enough to push others down.
LATE = [line(f"0{h}:00", "H", f"P{h}", "10.00", from_bank="030") for h in (1, 2, 3, 4)]


def deliver(spark, lake, name, rows, when, header=HEADER):
    folder = Path(tempfile.mkdtemp(dir=lake))
    (folder / name).write_text("\n".join([header, *rows]) + "\n", encoding="utf-8", newline="")
    return bronze.ingest(spark, folder / name, when, lake)


def process(spark, lake, run_id, as_of=LATER, rules=RULES, release=True):
    silver.build(spark, lake, run_id, as_of)
    report = quality.check(spark, lake, run_id, as_of)
    if report["passed"] and release:
        summaries.build(spark, lake, run_id, DATE)
        queue.build(spark, lake, run_id, rules, DATE)
        publish.publish(spark, lake, run_id, DATE, RULES_FILE)
    return report


def published(lake, run_id=None):
    run_id = run_id or publish.current_version(lake, DATE)["run_id"]
    path = Path(lake) / "published" / f"date={DATE}" / "versions" / run_id / "queue.csv"
    with open(path, newline="") as f:
        return [{k: r[k] for k in ("rank", "case_ref", "score")} for r in csv.DictReader(f)]


def silver_rows(spark, lake, run_id):
    return spark.read.parquet(str(Path(lake) / "runs" / run_id / "silver"))


def duplicate_delivery(spark, lake):
    twins = [BASE[0], BASE[0]]
    first = deliver(spark, lake, "day.csv", twins, "2022-09-02T07:00:00Z")["rows_added"]
    replay = deliver(spark, lake, "renamed.csv", twins, "2022-09-02T08:00:00Z")["rows_added"]
    process(spark, lake, "r", release=False)
    observed = {"first": first, "replay": replay, "silver": silver_rows(spark, lake, "r").count()}
    return ("Replay a file under a new name; the file holds two identical rows",
            {"first": 2, "replay": 0, "silver": 2}, observed)


def currency_conversion(spark, lake):
    row = line("09:00", "A", "B", "100.00", received="90.00", received_currency="Euro")
    deliver(spark, lake, "d.csv", [row], "2022-09-02T07:00:00Z")
    process(spark, lake, "r")
    rows = spark.read.parquet(str(lake / "runs/r/gold/bank_summary")).collect()
    observed = {f"{r.bank} {r.currency}": [float(r.total_paid), float(r.total_received)] for r in rows}
    return ("Transfer paid 100 US Dollar, received 90 Euro",
            {"010 US Dollar": [100.0, 0.0], "020 Euro": [0.0, 90.0]}, observed)


def midnight_boundary(spark, lake):
    from datetime import datetime
    cols = "transaction_id string, from_bank string, from_account string, payment_currency string, event_time timestamp"
    times = {"minute_too_old": datetime(2022, 9, 1, 23, 59), "exactly_24h": datetime(2022, 9, 2, 0, 0),
             "minute_before": datetime(2022, 9, 2, 23, 59), "same_time": datetime(2022, 9, 3, 0, 0),
             "target": datetime(2022, 9, 3, 0, 0)}
    rows = [(k, "010", "A", "US Dollar", v) for k, v in times.items()]
    observed = []
    for ordered in (rows, rows[::-1]):
        out = prior_24h(spark.createDataFrame(ordered, cols).repartition(3)).collect()
        observed.append({r.transaction_id: r.prior_24h for r in out}["target"])
    return ("Payments at -24h01m, -24h, -1m and the same time; then reversed order", [2, 2], observed)


def incomplete_feed(spark, lake):
    deliver(spark, lake, "day.csv", BASE, "2022-09-02T07:00:00Z")
    process(spark, lake, "good", "2022-09-02T08:00:00Z")
    short_header = HEADER.replace(",Payment Format", "")
    deliver(spark, lake, "partner.csv", [LATE[0].replace(",ACH", "")], "2022-09-02T09:15:00Z", short_header)
    failed = process(spark, lake, "bad", "2022-09-02T09:30:00Z")["passed"]
    visible = publish.current_version(lake, DATE)["run_id"]
    deliver(spark, lake, "partner.csv", [LATE[0]], "2022-09-02T10:00:00Z")
    process(spark, lake, "fixed", "2022-09-02T10:30:00Z")
    observed = {"gate_passed": failed, "visible_after_failure": visible,
                "visible_after_fix": publish.current_version(lake, DATE)["run_id"]}
    return ("Delivery without the Payment Format column, then a corrected one",
            {"gate_passed": False, "visible_after_failure": "good", "visible_after_fix": "fixed"}, observed)


def late_partner_file(spark, lake):
    rules = {**RULES, "queue_size": 3}
    deliver(spark, lake, "main.csv", BASE, "2022-09-02T07:00:00Z")
    process(spark, lake, "v1", "2022-09-02T08:00:00Z", rules)
    deliver(spark, lake, "late.csv", LATE, "2022-09-02T09:15:00Z")
    process(spark, lake, "v2", "2022-09-02T09:30:00Z", rules)
    clean = lake / "clean"
    clean.mkdir()
    deliver(spark, clean, "all.csv", BASE + LATE, "2022-09-02T09:15:00Z")
    process(spark, clean, "c", "2022-09-02T09:30:00Z", rules)

    def shape(folder, run_id):  # file checksums differ in a rebuild, so compare business content
        rows = queue.rank(queue.score(silver_rows(spark, folder, run_id), rules), rules)
        return sorted((r.rank, r.from_account, r.to_account, r.score) for r in rows.collect())

    old, new = published(lake, "v1"), published(lake, "v2")
    last = old[-1]["case_ref"]
    observed = {"backfill_equals_clean_rebuild": shape(lake, "v2") == shape(clean, "c"),
                "old_last_case_still_listed": last in [r["case_ref"] for r in new]}
    return (f"Release 4 withheld payments after publication (case {last}; old {old}; new {new})",
            {"backfill_equals_clean_rebuild": True, "old_last_case_still_listed": False}, observed)


def interrupted_release(spark, lake):
    deliver(spark, lake, "day.csv", BASE, "2022-09-02T07:00:00Z")
    process(spark, lake, "v1", "2022-09-02T08:00:00Z")
    deliver(spark, lake, "late.csv", LATE, "2022-09-02T09:15:00Z")
    real = publish.write_csv

    def crash(*args):
        raise RuntimeError("simulated crash during write")
    publish.write_csv = crash
    try:
        process(spark, lake, "v2", "2022-09-02T09:30:00Z")
    except RuntimeError:
        pass
    finally:
        publish.write_csv = real
    during = publish.current_version(lake, DATE)["run_id"]
    process(spark, lake, "v2", "2022-09-02T09:30:00Z")
    cases = [r["case_ref"] for r in published(lake)]
    observed = {"reader_during_failure": during, "after_retry": publish.current_version(lake, DATE)["run_id"],
                "duplicate_cases": len(cases) - len(set(cases))}
    return ("Crash while writing version v2, then retry",
            {"reader_during_failure": "v1", "after_retry": "v2", "duplicate_cases": 0}, observed)


def review_capacity(spark, lake):
    tied = [line("09:00", s, r, "10.00") for s, r in (("A", "B"), ("C", "D"))]
    rows = [tied[0], tied[1], line("10:00", "A", "E", "10.00"), line("10:00", "C", "F", "10.00")]
    deliver(spark, lake, "d.csv", rows, "2022-09-02T07:00:00Z")
    process(spark, lake, "r", release=False)
    table = silver_rows(spark, lake, "r")

    def pick(df, size):
        small = {**RULES, "queue_size": size}
        return [r.transaction_id for r in queue.rank(queue.score(df, small), small).orderBy("rank").collect()]

    two, one = pick(table, 2), pick(table, 1)
    observed = {"same_after_repartition": pick(table.repartition(7), 1) == one,
                "kept_is_first_of_two": one == two[:1], "tied_candidates": len(two)}
    return (f"Two equal-score cases, capacity 2 to 1; loses its place: {two[-1][:16]}",
            {"same_after_repartition": True, "kept_is_first_of_two": True, "tied_candidates": 2}, observed)


def audit_request(spark, lake):
    deliver(spark, lake, "d.csv", BASE, "2022-09-02T07:00:00Z")
    process(spark, lake, "r")

    def target(run_id, out):
        write_audit(spark, lake, run_id, RULES, out)
        with open(out, newline="") as f:
            row = next(r for r in csv.reader(f) if r[0] == "2022/09/01 11:00")
        return row[-2:]

    before = target("r", lake / "a.csv")
    # A has earlier payments at 09:00 and 10:00, to two payees first paid today.
    by_hand = ["2", str(float(RULES["velocity"]["weight"] * 2 / RULES["velocity"]["full_at"]
                              + RULES["new_payees"]["weight"] * 2 / RULES["new_payees"]["full_at"]))]
    changed = lake / "changed"
    changed.mkdir()
    rows = [r[:-1] + "1" for r in BASE] + [line("23:00", "A", "Z", "999.00", 1)]
    deliver(spark, changed, "d.csv", rows, "2022-09-02T07:00:00Z")
    process(spark, changed, "r", release=False)
    write_audit(spark, changed, "r", RULES, changed / "a.csv")
    with open(changed / "a.csv", newline="") as f:
        after = next(r for r in csv.reader(f) if r[0] == "2022/09/01 11:00")[-2:]
    return ("Flip every label and add a later payment",
            {"from_source_rows": by_hand, "after_change": by_hand},
            {"from_source_rows": before, "after_change": after})


EXPERIMENTS = [duplicate_delivery, currency_conversion, midnight_boundary, incomplete_feed,
               late_partner_file, interrupted_release, review_capacity, audit_request]


def run_all(spark, out):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    results = []
    for number, experiment in enumerate(EXPERIMENTS, 1):
        lake = Path(tempfile.mkdtemp())
        change, expected, observed = experiment(spark, lake)
        results.append({"experiment": number, "name": experiment.__name__, "input_change": change,
                        "expected": expected, "observed": observed, "passed": expected == observed,
                        "proof": f"expected == observed, asserted in tools/experiments.py:{experiment.__name__}"})
        shutil.rmtree(lake)
    (out / "experiments.json").write_text(json.dumps(results, indent=2))
    return results


if __name__ == "__main__":
    import sys
    spark = get_spark("experiments")
    results = run_all(spark, sys.argv[1] if len(sys.argv) > 1 else "/opt/lake/results")
    for r in results:
        print(r["experiment"], r["name"], "PASS" if r["passed"] else f"FAIL {r['observed']}")
    spark.stop()
    sys.exit(0 if all(r["passed"] for r in results) else 1)
