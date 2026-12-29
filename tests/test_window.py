from datetime import datetime


from jobs.features import prior_24h


def payment(tid, day, hour, minute, currency="US Dollar"):
    return (tid, "010", "A1", currency, datetime(2022, 9, day, hour, minute))


def test_boundaries_and_row_order(spark):
    rows = [
        payment("too_old", 1, 11, 59),        # 24 h + 1 min before: out
        payment("exactly_24h", 1, 12, 0),     # in
        payment("minute_before", 2, 11, 59),  # in
        payment("same_time", 2, 12, 0),       # out
        payment("target", 2, 12, 0),
        payment("other_currency", 2, 11, 0, "Euro"),
    ]
    columns = "transaction_id string, from_bank string, from_account string, payment_currency string, event_time timestamp"
    for ordered in (rows, rows[::-1]):
        df = spark.createDataFrame(ordered, columns).repartition(3)
        counts = {r.transaction_id: r.prior_24h for r in prior_24h(df).collect()}
        assert counts["target"] == 2
