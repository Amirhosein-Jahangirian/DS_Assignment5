import json
from datetime import datetime
from decimal import Decimal

from jobs.queue import evidence, rank, score

RULES = json.load(open("config/rules.json"))
COLUMNS = ("transaction_id string, file_sha256 string, row_number long, event_time timestamp, "
           "event_date string, from_bank string, from_account string, to_bank string, "
           "to_account string, amount_paid decimal(28,8), payment_currency string, "
           "amount_received decimal(28,8), receiving_currency string, is_laundering int")


def row(tid, hour, sender, receiver, amount, label=0, to_bank="020"):
    value = Decimal(amount)
    return (tid, "f", int(tid[1:]), datetime(2022, 9, 1, hour), "2022-09-01",
            "010", sender, to_bank, receiver, value, "Euro", value, "Euro", label)


# t1 pays 100 to (010, A), who sends 95 on in t2.
ROWS = [row("t1", 9, "X", "A", "100", to_bank="010"), row("t2", 10, "A", "B", "95"),
        row("t3", 11, "A", "C", "5"), row("t4", 12, "A", "D", "5"),
        row("t5", 12, "A", "E", "5")]


def run(spark, rows, rules=RULES):
    silver = spark.createDataFrame(rows, COLUMNS).repartition(4)
    queue = rank(score(silver, rules), rules)
    return silver, queue, [(r.rank, r.transaction_id, r.score) for r in queue.orderBy("rank").collect()]


def test_signals_evidence_and_stable_order(spark):
    silver, queue, first = run(spark, ROWS)
    by_id = {r.transaction_id: r for r in queue.collect()}
    assert by_id["t2"].pass_through_points == 40          # 95 out after 100 in
    assert by_id["t4"].prior_24h == 2 and by_id["t4"].new_payees == 2
    found = {(e.signal, e.transaction_id) for e in evidence(queue, silver, RULES).collect()
             if e.case_id == "t2"}
    assert found == {("pass_through", "t1")}
    assert run(spark, ROWS[::-1])[2] == first


def test_labels_do_not_change_scores_and_cutoff_holds(spark):
    flipped = [r[:-1] + (1,) for r in ROWS]
    assert run(spark, ROWS)[2] == run(spark, flipped)[2]
    small = {**RULES, "queue_size": 2}
    assert run(spark, ROWS, small)[2] == run(spark, ROWS)[2][:2]
