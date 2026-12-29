from jobs import quality, summaries
from tests.conftest import LATER


def test_two_currency_transfer_reaches_both_banks(spark, lake):
    quality.check(spark, lake, "r1", LATER)
    summaries.build(spark, lake, "r1")
    rows = {(r.event_date, r.bank, r.currency): r
            for r in spark.read.parquet(str(lake / "runs/r1/gold/bank_summary")).collect()}
    assert rows[("2022-09-01", "020", "US Dollar")].total_paid == 100
    assert rows[("2022-09-01", "030", "Euro")].total_received == 90
