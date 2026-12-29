"""Gold: what each bank paid and received, per day and currency. No exchange rates."""
import argparse
from pathlib import Path

from pyspark.sql import functions as F

from jobs.quality import require_passed
from jobs.session import get_spark

KEYS = ["event_date", "bank", "currency"]


def summarize(silver):
    paid = (silver.groupBy("event_date", F.col("from_bank").alias("bank"),
                           F.col("payment_currency").alias("currency"))
            .agg(F.count("*").alias("payments_out"), F.sum("amount_paid").alias("total_paid")))
    received = (silver.groupBy("event_date", F.col("to_bank").alias("bank"),
                               F.col("receiving_currency").alias("currency"))
                .agg(F.count("*").alias("payments_in"),
                     F.sum("amount_received").alias("total_received")))
    return paid.join(received, KEYS, "full_outer").fillna(
        0, subset=["payments_out", "total_paid", "payments_in", "total_received"])


def build(spark, lake, run_id, date=None):
    run = Path(lake) / "runs" / run_id
    require_passed(run)
    silver = spark.read.parquet(str(run / "silver"))
    path = str(run / "gold" / "bank_summary")
    if date:
        summarize(silver.filter(F.col("event_date") == date)).write.mode("overwrite").parquet(path)
    else:
        summarize(silver).write.mode("overwrite").partitionBy("event_date").parquet(path)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--date", help="only build this event date")
    a = p.parse_args()
    spark = get_spark("summaries")
    build(spark, a.lake, a.run_id, a.date)
    spark.stop()
